package search

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func setupSearchTestEnv(t *testing.T) (*storage.Repository, *LocalFTSIndex, *ppcrypto.Identity) {
	t.Helper()
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	repo := storage.NewRepository(db)
	idx, err := NewLocalFTSIndex(repo)
	if err != nil {
		t.Fatalf("NewLocalFTSIndex: %v", err)
	}
	id, err := ppcrypto.GenerateIdentity("search-tester", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	return repo, idx, id
}

func makeSignedManifest(t *testing.T, id *ppcrypto.Identity, title string, vis pbv1.SwarmVisibility, seedByte byte, files []*pbv1.FileEntry) *pbv1.ContentManifest {
	t.Helper()
	m := &pbv1.ContentManifest{
		InfoHashV2:      bytes.Repeat([]byte{seedByte}, 32),
		PieceLength:     16384,
		Title:           title,
		IsDirectory:     len(files) > 1,
		TotalSizeBytes:  1024,
		Files:           files,
		CreatedAt:       time.Now().UTC().Unix(),
		SwarmVisibility: vis,
	}
	if err := id.SignContentManifest(m); err != nil {
		t.Fatalf("SignContentManifest: %v", err)
	}
	return m
}

func TestLocalFTSMultiGroupDiacriticsTagsSanitizationAndRemove(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, idx, id := setupSearchTestEnv(t)

	for _, g := range []storage.GroupRecord{
		{GroupID: "grp-jazz", Name: "Jazz Club", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, KeyEpoch: 1, GroupSecret: bytes.Repeat([]byte{0x11}, 32), CreatedAt: 1000},
		{GroupID: "grp-work", Name: "Work Docs", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE, KeyEpoch: 1, GroupSecret: bytes.Repeat([]byte{0x22}, 32), CreatedAt: 1001},
	} {
		if err := repo.CreateGroup(ctx, g); err != nil {
			t.Fatalf("CreateGroup %s: %v", g.GroupID, err)
		}
	}

	jazzManifest := makeSignedManifest(t, id, "Jazz Collection", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, 0xA1, []*pbv1.FileEntry{
		{
			RelativePath: "Miles Davis/Kind of Blue/01-So-What.flac",
			SizeBytes:    32000000,
			PiecesRoot:   bytes.Repeat([]byte{0x31}, 32),
			MimeType:     "audio/flac",
			Tags: map[string]string{
				"artist":      "Miles Davis",
				"album":       "Kind of Blue",
				"title":       "So What",
				"genre":       "Modal Jazz",
				"duration_ms": "562000",
			},
		},
		{
			RelativePath: "João Gilberto/Chega de Saudade/01-Desafinado.mp3",
			SizeBytes:    8000000,
			PiecesRoot:   bytes.Repeat([]byte{0x32}, 32),
			MimeType:     "audio/mpeg",
			Tags: map[string]string{
				"artist": "João Gilberto",
				"album":  "Chega de Saudade",
				"title":  "Desafinado",
				"genre":  "Bossa Nova",
			},
		},
	})
	workManifest := makeSignedManifest(t, id, "Q4 Planning", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, 0xB2, []*pbv1.FileEntry{
		{
			RelativePath: "reports/q4-architecture-notes.md",
			SizeBytes:    4096,
			PiecesRoot:   bytes.Repeat([]byte{0x33}, 32),
			MimeType:     "text/markdown",
			Tags:         map[string]string{"topic": "Miles ahead roadmap"},
		},
	})

	if err := idx.IndexManifest(ctx, "grp-jazz", jazzManifest); err != nil {
		t.Fatalf("IndexManifest jazz: %v", err)
	}
	if err := idx.IndexManifest(ctx, "grp-work", workManifest); err != nil {
		t.Fatalf("IndexManifest work: %v", err)
	}

	// 1. Tag phrase search: "Miles Davis" matches only the jazz track and preserves structured fields.
	hits, err := idx.Query(ctx, SearchRequest{Query: `"Miles Davis"`})
	if err != nil {
		t.Fatalf("Query Miles Davis: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("Miles Davis hits = %d, want 1", len(hits))
	}
	h := hits[0]
	if h.GroupID != "grp-jazz" || h.GroupName != "Jazz Club" || h.ManifestID != jazzManifest.ManifestId {
		t.Fatalf("unexpected hit group/manifest metadata: %+v", h)
	}
	if !bytes.Equal(h.PiecesRoot, bytes.Repeat([]byte{0x31}, 32)) {
		t.Fatalf("pieces_root mismatch")
	}
	if h.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		t.Fatalf("visibility = %s, want ISOLATED", h.SwarmVisibility)
	}
	if h.Tags["artist"] != "Miles Davis" || h.Tags["album"] != "Kind of Blue" {
		t.Fatalf("unexpected parsed tags: %+v", h.Tags)
	}

	// 2. Multi-group query ("Miles") matches both groups; group filter scopes strictly to one group.
	allMiles, err := idx.Query(ctx, SearchRequest{Query: "Miles"})
	if err != nil {
		t.Fatalf("Query Miles all groups: %v", err)
	}
	if len(allMiles) != 2 {
		t.Fatalf("Query Miles all groups = %d, want 2", len(allMiles))
	}

	workOnlyMiles, err := idx.Query(ctx, SearchRequest{Query: "Miles", GroupIDs: []string{"grp-work"}})
	if err != nil {
		t.Fatalf("Query Miles work only: %v", err)
	}
	if len(workOnlyMiles) != 1 || workOnlyMiles[0].GroupID != "grp-work" {
		t.Fatalf("Query Miles work only = %+v, want 1 hit in grp-work", workOnlyMiles)
	}

	// 3. Diacritic-insensitive search: "joao" matches "João Gilberto".
	joaoHits, err := idx.Query(ctx, SearchRequest{Query: "joao"})
	if err != nil {
		t.Fatalf("Query joao: %v", err)
	}
	if len(joaoHits) != 1 || joaoHits[0].FileName != "01-Desafinado.mp3" {
		t.Fatalf("Query joao = %+v, want [01-Desafinado.mp3]", joaoHits)
	}

	// 4. Special-character & FTS5 operator sanitization must never return syntax errors.
	nastyQueries := []string{
		`C++`,
		`artist:Miles`,
		`(Miles) -Davis`,
		`"unterminated quote`,
		`***`,
		`---`,
		`AND OR NOT`,
		`01-So-What.flac`,
		`""`,
		`   `,
	}
	for _, q := range nastyQueries {
		if _, err := idx.Query(ctx, SearchRequest{Query: q}); err != nil {
			t.Errorf("Query(%q) returned syntax/runtime error: %v", q, err)
		}
	}

	// 5. RemoveManifest deletes entries cleanly from both files_catalog and files_fts.
	if err := idx.RemoveManifest(ctx, "grp-jazz", jazzManifest.ManifestId); err != nil {
		t.Fatalf("RemoveManifest: %v", err)
	}
	afterRemove, err := idx.Query(ctx, SearchRequest{Query: `"Miles Davis"`})
	if err != nil {
		t.Fatalf("Query after remove: %v", err)
	}
	if len(afterRemove) != 0 {
		t.Fatalf("expected 0 hits after RemoveManifest, got %d", len(afterRemove))
	}
	// Work group entries remain intact.
	remainingWork, err := idx.Query(ctx, SearchRequest{Query: "architecture"})
	if err != nil {
		t.Fatalf("Query remaining work: %v", err)
	}
	if len(remainingWork) != 1 || remainingWork[0].GroupID != "grp-work" {
		t.Fatalf("expected work entry intact, got %+v", remainingWork)
	}
}
