package indexer

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestIndexPathBEP52DeterminismAndSubdirExclusion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	id, err := ppcrypto.GenerateIdentity("indexer-test", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	workDir := filepath.Join(t.TempDir(), "work")
	docsDir := filepath.Join(workDir, "docs")
	projectsDir := filepath.Join(workDir, "projects")
	for _, d := range []string{docsDir, projectsDir} {
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatalf("MkdirAll %s: %v", d, err)
		}
	}

	largePayload := make([]byte, 80*1024+137) // spans >5 pieces at 16 KiB
	if _, err := rand.Read(largePayload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	writeTestFile(t, filepath.Join(workDir, "readme.txt"), []byte("peerpolis milestone 2 readme"))
	writeTestFile(t, filepath.Join(docsDir, "spec.bin"), largePayload)
	writeTestFile(t, filepath.Join(docsDir, "empty.txt"), nil)
	writeTestFile(t, filepath.Join(projectsDir, "secret.txt"), []byte("group-2-only-secret"))

	fixedTime := int64(1735689600)
	opts := IndexOptions{
		LocalPath:       workDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PublicTrackers:  []string{"udp://tracker.example.org:6969/announce"}, // must be stripped for ISOLATED
		GenerateHybrid:  true,                                                // must be forced false for ISOLATED
		ExcludeSubpaths: []string{projectsDir},
		CreatedAt:       fixedTime,
	}

	res1, err := IndexPath(ctx, id, opts)
	if err != nil {
		t.Fatalf("IndexPath run 1: %v", err)
	}
	res2, err := IndexPath(ctx, id, opts)
	if err != nil {
		t.Fatalf("IndexPath run 2: %v", err)
	}

	if !bytes.Equal(res1.Manifest.InfoHashV2, res2.Manifest.InfoHashV2) {
		t.Fatalf("info_hash_v2 not deterministic: %x != %x", res1.Manifest.InfoHashV2, res2.Manifest.InfoHashV2)
	}
	if res1.Manifest.ManifestId != res2.Manifest.ManifestId {
		t.Fatalf("manifest_id not deterministic: %s != %s", res1.Manifest.ManifestId, res2.Manifest.ManifestId)
	}
	if len(res1.Manifest.InfoHashV2) != 32 {
		t.Fatalf("info_hash_v2 length = %d, want 32", len(res1.Manifest.InfoHashV2))
	}
	if len(res1.Manifest.InfoHashV1) != 0 || res1.HasV1 {
		t.Fatalf("ISOLATED manifest must not emit info_hash_v1")
	}
	if len(res1.Manifest.PublicTrackers) != 0 {
		t.Fatalf("ISOLATED manifest must strip public_trackers, got %v", res1.Manifest.PublicTrackers)
	}

	// Verify signature validity.
	if err := ppcrypto.VerifyContentManifest(res1.Manifest); err != nil {
		t.Fatalf("VerifyContentManifest: %v", err)
	}

	// Verify subdirectory permission boundary excluded projects/secret.txt.
	if len(res1.Manifest.Files) != 3 {
		t.Fatalf("expected 3 files (excluding projects/secret.txt), got %d", len(res1.Manifest.Files))
	}
	for _, fe := range res1.Manifest.Files {
		if fe.RelativePath == "projects/secret.txt" {
			t.Fatalf("excluded child mount file leaked into parent manifest")
		}
		if fe.SizeBytes > 0 && len(fe.PiecesRoot) != 32 {
			t.Fatalf("non-empty file %s pieces_root len = %d, want 32", fe.RelativePath, len(fe.PiecesRoot))
		}
		if fe.SizeBytes == 0 && len(fe.PiecesRoot) != 0 {
			t.Fatalf("empty file %s should have empty pieces_root", fe.RelativePath)
		}
	}

	// Verify parsed BEP 52 MetaInfo structure and piece layers.
	mi, err := metainfo.Load(bytes.NewReader(res1.MetaInfoBytes))
	if err != nil {
		t.Fatalf("metainfo.Load: %v", err)
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo: %v", err)
	}
	if !info.HasV2() || info.HasV1() {
		t.Fatalf("expected pure BEP 52 v2 info (HasV2=%t HasV1=%t)", info.HasV2(), info.HasV1())
	}
	if info.Private == nil || !*info.Private {
		t.Fatalf("ISOLATED metainfo must set BEP 27 private=true")
	}
	if err := metainfo.ValidatePieceLayers(mi.PieceLayers, &info.FileTree, info.PieceLength); err != nil {
		t.Fatalf("ValidatePieceLayers: %v", err)
	}

	// Verify user directory remained strictly untouched (no extra sidecar files created).
	entries, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatalf("ReadDir workDir: %v", err)
	}
	if len(entries) != 3 { // docs, projects, readme.txt
		t.Fatalf("expected user directory untouched with 3 entries, got %d", len(entries))
	}
}

func TestIndexPathHybridV1V2(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	id, err := ppcrypto.GenerateIdentity("hybrid-indexer-test", time.Now(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	dir := filepath.Join(t.TempDir(), "album")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	bufA := make([]byte, 20000)
	bufB := make([]byte, 40000)
	_, _ = rand.Read(bufA)
	_, _ = rand.Read(bufB)
	writeTestFile(t, filepath.Join(dir, "01-intro.bin"), bufA)
	writeTestFile(t, filepath.Join(dir, "02-main.bin"), bufB)

	res, err := IndexPath(ctx, id, IndexOptions{
		LocalPath:       dir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		GenerateHybrid:  true,
		PublicTrackers:  []string{"http://127.0.0.1:1/announce"},
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath hybrid: %v", err)
	}

	if !res.HasV1 || len(res.Manifest.InfoHashV1) != 20 || len(res.Manifest.InfoHashV2) != 32 {
		t.Fatalf("expected both 20-byte v1 and 32-byte v2 infohashes (hasV1=%t v1=%d v2=%d)",
			res.HasV1, len(res.Manifest.InfoHashV1), len(res.Manifest.InfoHashV2))
	}
	if len(res.Manifest.PublicTrackers) != 1 {
		t.Fatalf("expected 1 public tracker preserved for HYBRID_RECIPROCAL, got %v", res.Manifest.PublicTrackers)
	}

	mi, err := metainfo.Load(bytes.NewReader(res.MetaInfoBytes))
	if err != nil {
		t.Fatalf("metainfo.Load: %v", err)
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		t.Fatalf("UnmarshalInfo: %v", err)
	}
	if !info.HasV1() || !info.HasV2() {
		t.Fatalf("expected hybrid v1+v2 metainfo (HasV1=%t HasV2=%t)", info.HasV1(), info.HasV2())
	}
	if !info.FilesArePieceAligned() {
		t.Fatalf("hybrid v1 files must be BEP 47 piece-aligned")
	}
	if err := metainfo.ValidatePieceLayers(mi.PieceLayers, &info.FileTree, info.PieceLength); err != nil {
		t.Fatalf("ValidatePieceLayers: %v", err)
	}
}

func writeTestFile(t *testing.T, p string, data []byte) {
	t.Helper()
	if err := os.WriteFile(p, data, 0o640); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}
