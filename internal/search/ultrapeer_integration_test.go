package search

import (
	"bytes"
	"context"
	"testing"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/peerpolis/peerpolis/internal/control"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestMilestone6A_UltrapeerStarTopology verifies Integration Test A:
// Leaf A (not directly connected to Leaf C) publishes a signed audio manifest in GROUP_TIER_PUBLIC
// and registers its BloomFilterSummary with Ultrapeer B; Leaf C queries Ultrapeer B over
// /peerpolis/search/1.0.0 and receives Leaf A's verified manifest hit without having Leaf A's
// catalog locally. It also proves Bloom pruning skips forwarding unrelated queries to Leaf A.
func TestMilestone6A_UltrapeerStarTopology(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	leafAHost, _, _, leafARouter, leafAGM := setupLoopbackRouterNode(t, "leaf-a", false)
	upBHost, _, _, upBRouter, upBGM := setupLoopbackRouterNode(t, "ultrapeer-b", true)
	leafCHost, leafCRepo, leafCFTS, leafCRouter, leafCGM := setupLoopbackRouterNode(t, "leaf-c", false)

	for _, gm := range []*control.GroupManager{leafAGM, upBGM, leafCGM} {
		if _, err := gm.EnsurePublicGroup(ctx, "", 0, nil); err != nil {
			t.Fatalf("EnsurePublicGroup: %v", err)
		}
	}

	// Star topology: Leaf A <-> Ultrapeer B <-> Leaf C (no direct link between Leaf A and Leaf C).
	connectHosts(t, leafAHost, upBHost)
	connectHosts(t, leafCHost, upBHost)
	leafARouter.AddUltrapeer(upBHost.PeerID())
	leafCRouter.AddUltrapeer(upBHost.PeerID())

	if leafAHost.Raw().Network().Connectedness(leafCHost.PeerID()) == network.Connected {
		t.Fatalf("Leaf A and Leaf C must not be directly connected")
	}

	// Leaf A publishes a signed audio ContentManifest in GROUP_TIER_PUBLIC.
	audioManifest := makeSignedManifest(
		t,
		leafAHost.Identity(),
		"Kind of Blue (1959)",
		pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		0xA5,
		[]*pbv1.FileEntry{
			{
				RelativePath: "Miles Davis/Kind of Blue/01-So-What.flac",
				SizeBytes:    42_000_000,
				PiecesRoot:   bytes.Repeat([]byte{0xB5}, 32),
				MimeType:     "audio/flac",
				Tags: map[string]string{
					"artist":      "Miles Davis",
					"album":       "Kind of Blue",
					"title":       "So What",
					"genre":       "Modal Jazz",
					"duration_ms": "562000",
				},
			},
		},
	)
	if _, err := leafAGM.PublishManifest(ctx, control.PublicGroupID, audioManifest); err != nil {
		t.Fatalf("Leaf A PublishManifest: %v", err)
	}

	// Leaf A explicitly registers its signed BloomFilterSummary with Ultrapeer B.
	if err := leafARouter.PushBloomSummary(ctx, control.PublicGroupID, upBHost.PeerID()); err != nil {
		t.Fatalf("Leaf A PushBloomSummary: %v", err)
	}
	if upBRouter.RegisteredLeafCount(control.PublicGroupID) != 1 {
		t.Fatalf("Ultrapeer B RegisteredLeafCount = %d, want 1", upBRouter.RegisteredLeafCount(control.PublicGroupID))
	}

	// Confirm Leaf C has zero local catalog entries for Leaf A's manifest.
	localFilesC, err := leafCRepo.ListCatalogFilesByGroup(ctx, control.PublicGroupID)
	if err != nil {
		t.Fatalf("Leaf C ListCatalogFilesByGroup: %v", err)
	}
	if len(localFilesC) != 0 {
		t.Fatalf("expected Leaf C local catalog to be empty, got %d files", len(localFilesC))
	}

	// Leaf C queries via SearchIndex.Query (merged local + Ultrapeer search).
	hits, err := leafCFTS.Query(ctx, SearchRequest{
		Query:          "Miles Davis",
		GroupIDs:       []string{control.PublicGroupID},
		MimeTypePrefix: "audio/",
		Limit:          20,
	})
	if err != nil {
		t.Fatalf("Leaf C Query: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("Leaf C Query hits = %d, want 1", len(hits))
	}
	hit := hits[0]
	if !hit.Remote {
		t.Fatalf("expected Remote=true for Ultrapeer hit, got %+v", hit)
	}
	if hit.GroupID != control.PublicGroupID || hit.ManifestID != audioManifest.ManifestId {
		t.Fatalf("unexpected hit group/manifest: %+v", hit)
	}
	if hit.FileName != "01-So-What.flac" || hit.Tags["artist"] != "Miles Davis" || hit.Tags["album"] != "Kind of Blue" {
		t.Fatalf("unexpected hit metadata: %+v", hit)
	}
	if !bytes.Equal(hit.InfoHashV2, audioManifest.InfoHashV2) || !bytes.Equal(hit.PiecesRoot, audioManifest.Files[0].PiecesRoot) {
		t.Fatalf("hit hashes do not match signed manifest")
	}

	// Verify Bloom filter pruning: querying an absent term must NOT forward a stream to Leaf A.
	beforeLeafAQueries := leafARouter.ProcessedQueries()
	missHits, err := leafCFTS.Query(ctx, SearchRequest{
		Query:    "QuantumMechanicsNonexistentTrack98765",
		GroupIDs: []string{control.PublicGroupID},
	})
	if err != nil {
		t.Fatalf("Leaf C miss Query: %v", err)
	}
	if len(missHits) != 0 {
		t.Fatalf("expected 0 miss hits, got %d", len(missHits))
	}
	if leafARouter.ProcessedQueries() != beforeLeafAQueries {
		t.Fatalf("Bloom pruning failed: Leaf A processed %d queries after miss (was %d)",
			leafARouter.ProcessedQueries(), beforeLeafAQueries)
	}
}

// TestMilestone6A_UltrapeerTriangleLoopPrevention wires three Ultrapeers in a cycle
// (U1 <-> U2 <-> U3 <-> U1), attaches Leaf A to U3 and Leaf C to U1, and verifies that:
//  1. Leaf C discovers Leaf A's verified manifest via multi-hop forwarding (TTL=3).
//  2. Every Ultrapeer processes the query_id at most once (zero routing loops).
func TestMilestone6A_UltrapeerTriangleLoopPrevention(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	u1Host, _, _, u1Router, u1GM := setupLoopbackRouterNode(t, "ultrapeer-1", true)
	u2Host, _, _, u2Router, u2GM := setupLoopbackRouterNode(t, "ultrapeer-2", true)
	u3Host, _, _, u3Router, u3GM := setupLoopbackRouterNode(t, "ultrapeer-3", true)
	leafAHost, _, _, leafARouter, leafAGM := setupLoopbackRouterNode(t, "triangle-leaf-a", false)
	leafCHost, _, leafCFTS, leafCRouter, leafCGM := setupLoopbackRouterNode(t, "triangle-leaf-c", false)

	for _, gm := range []*control.GroupManager{u1GM, u2GM, u3GM, leafAGM, leafCGM} {
		if _, err := gm.EnsurePublicGroup(ctx, "", 0, nil); err != nil {
			t.Fatalf("EnsurePublicGroup: %v", err)
		}
	}

	// Wire triangle cycle: U1 <-> U2 <-> U3 <-> U1.
	connectHosts(t, u1Host, u2Host)
	connectHosts(t, u2Host, u3Host)
	connectHosts(t, u3Host, u1Host)

	u1Router.AddUltrapeer(u2Host.PeerID())
	u1Router.AddUltrapeer(u3Host.PeerID())
	u2Router.AddUltrapeer(u1Host.PeerID())
	u2Router.AddUltrapeer(u3Host.PeerID())
	u3Router.AddUltrapeer(u1Host.PeerID())
	u3Router.AddUltrapeer(u2Host.PeerID())

	// Leaf A attaches exclusively to U3; Leaf C attaches exclusively to U1.
	connectHosts(t, leafAHost, u3Host)
	leafARouter.AddUltrapeer(u3Host.PeerID())

	connectHosts(t, leafCHost, u1Host)
	leafCRouter.AddUltrapeer(u1Host.PeerID())

	audioManifest := makeSignedManifest(
		t,
		leafAHost.Identity(),
		"Chega de Saudade",
		pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		0xC4,
		[]*pbv1.FileEntry{
			{
				RelativePath: "João Gilberto/01-Desafinado.opus",
				SizeBytes:    6_000_000,
				PiecesRoot:   bytes.Repeat([]byte{0xD4}, 32),
				MimeType:     "audio/opus",
				Tags: map[string]string{
					"artist": "João Gilberto",
					"title":  "Desafinado",
				},
			},
		},
	)
	if _, err := leafAGM.PublishManifest(ctx, control.PublicGroupID, audioManifest); err != nil {
		t.Fatalf("Leaf A PublishManifest: %v", err)
	}
	if err := leafARouter.PushBloomSummary(ctx, control.PublicGroupID, u3Host.PeerID()); err != nil {
		t.Fatalf("Leaf A PushBloomSummary to U3: %v", err)
	}

	// Leaf C queries U1 with diacritic-stripped "joao desafinado"; traverses triangle to U3 -> Leaf A.
	hits, err := leafCFTS.Query(ctx, SearchRequest{
		Query:    "joao desafinado",
		GroupIDs: []string{control.PublicGroupID},
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("Leaf C triangle Query: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("triangle Query hits = %d, want 1", len(hits))
	}
	if hits[0].ManifestID != audioManifest.ManifestId || !hits[0].Remote {
		t.Fatalf("unexpected triangle hit: %+v", hits[0])
	}

	// Verify loop prevention: every Ultrapeer and Leaf A processed this query_id at most once.
	if got := u1Router.ProcessedQueries(); got != 1 {
		t.Fatalf("U1 ProcessedQueries = %d, want 1", got)
	}
	if got := u2Router.ProcessedQueries(); got != 1 {
		t.Fatalf("U2 ProcessedQueries = %d, want 1", got)
	}
	if got := u3Router.ProcessedQueries(); got != 1 {
		t.Fatalf("U3 ProcessedQueries = %d, want 1", got)
	}
	if got := leafARouter.ProcessedQueries(); got != 1 {
		t.Fatalf("Leaf A ProcessedQueries = %d, want 1", got)
	}
	// In a fully connected triangle with TTL=3, at least one Ultrapeer must have dropped a duplicate.
	totalDropped := u1Router.DroppedDuplicates() + u2Router.DroppedDuplicates() + u3Router.DroppedDuplicates()
	if totalDropped == 0 {
		t.Fatalf("expected at least 1 duplicate query_id drop in Ultrapeer triangle, got 0")
	}
}
