package diag

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

type fakeSwarmDisplayProvider struct {
	mu        sync.Mutex
	calls     int
	requested [][]storage.SwarmManifestRef
	manifests map[storage.SwarmManifestRef]*pbv1.ContentManifest
	err       error
}

func (f *fakeSwarmDisplayProvider) GetManifestsByInfoHashBatch(_ context.Context, refs []storage.SwarmManifestRef, _ int) (map[storage.SwarmManifestRef]*pbv1.ContentManifest, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.requested = append(f.requested, append([]storage.SwarmManifestRef(nil), refs...))
	out := make(map[storage.SwarmManifestRef]*pbv1.ContentManifest, len(refs))
	for _, ref := range refs {
		if manifest := f.manifests[ref]; manifest != nil {
			out[ref] = manifest
		}
	}
	return out, f.err
}

func (f *fakeSwarmDisplayProvider) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeSwarmDisplayProvider) requests() [][]storage.SwarmManifestRef {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]storage.SwarmManifestRef, len(f.requested))
	for i := range f.requested {
		out[i] = append([]storage.SwarmManifestRef(nil), f.requested[i]...)
	}
	return out
}

func m40HashHex(seed byte) string {
	hash := make([]byte, 32)
	for i := range hash {
		hash[i] = seed
	}
	return hex.EncodeToString(hash)
}

func m40DecodeHash(t *testing.T, hexHash string) []byte {
	t.Helper()
	hash, err := hex.DecodeString(hexHash)
	if err != nil {
		t.Fatalf("decode hash %q: %v", hexHash, err)
	}
	return hash
}

func m40Swarm(groupID, hash string, visibility pbv1.SwarmVisibility, plane string) SwarmTelemetryEntry {
	return SwarmTelemetryEntry{
		GroupID:          groupID,
		InfoHashV2Hex:    hash,
		Visibility:       visibility,
		ClientPlane:      plane,
		ActivePeers:      1,
		ConnectedSeeders: 1,
		TotalBytes:       100,
		CompletedBytes:   100,
		Complete:         true,
	}
}

func m40Manifest(t *testing.T, hashHex, title string, visibility pbv1.SwarmVisibility, files ...*pbv1.FileEntry) *pbv1.ContentManifest {
	t.Helper()
	return &pbv1.ContentManifest{
		ManifestId:      "man-" + hashHex[:8],
		InfoHashV2:      m40DecodeHash(t, hashHex),
		Title:           title,
		SwarmVisibility: visibility,
		Files:           files,
	}
}

func m40File(artist, album, title string) *pbv1.FileEntry {
	return &pbv1.FileEntry{Tags: map[string]string{"artist": artist, "album": album, "title": title}}
}

func m40FindSummary(t *testing.T, snap *DiagnosticsSnapshot, hash string) *pbv1.SwarmBottleneckSummary {
	t.Helper()
	for _, summary := range snap.ActiveSwarms {
		if summary.GetInfoHashV2Hex() == hash {
			return summary
		}
	}
	t.Fatalf("summary %s not found", hash)
	return nil
}

func TestM40SwarmBottleneckDisplayFields(t *testing.T) {
	t.Parallel()

	hashPrivate := m40HashHex(0x11)
	hashPublic := m40HashHex(0x22)
	hashMismatch := m40HashHex(0x33)
	hashMissing := m40HashHex(0x44)

	entries := []SwarmTelemetryEntry{
		m40Swarm("g-private", hashPrivate, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
		m40Swarm("g-public", hashPublic, pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, "public"),
		m40Swarm("g-private", hashMismatch, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
		m40Swarm("g-private", hashMissing, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
	}
	provider := &fakeSwarmDisplayProvider{manifests: map[storage.SwarmManifestRef]*pbv1.ContentManifest{
		{GroupID: "g-private", InfoHashV2Hex: hashPrivate}: m40Manifest(t, hashPrivate, "Discovery", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			m40File("Daft Punk", "Discovery", "One More Time")),
		{GroupID: "g-public", InfoHashV2Hex: hashPublic}: m40Manifest(t, hashPublic, "", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
			m40File("Miles Davis", "Kind of Blue", "So What"),
			m40File("Miles Davis", "Kind of Blue", "Freddie Freeloader")),
		{GroupID: "g-private", InfoHashV2Hex: hashMismatch}: m40Manifest(t, hashMismatch, "Should Not Leak", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN),
	}}
	collector := NewCollector(CollectorConfig{
		Data:            fakeSwarmsProvider{entries: entries},
		DisplayMetadata: provider,
	})

	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	private := m40FindSummary(t, snap, hashPrivate)
	if private.GetDisplayTitle() != "Discovery" || private.GetDisplayArtist() != "Daft Punk" || private.GetDisplayAlbum() != "Discovery" {
		t.Fatalf("private display = %q/%q/%q", private.GetDisplayTitle(), private.GetDisplayArtist(), private.GetDisplayAlbum())
	}
	public := m40FindSummary(t, snap, hashPublic)
	if public.GetDisplayTitle() != "Kind of Blue" || public.GetDisplayArtist() != "Miles Davis" || public.GetDisplayAlbum() != "Kind of Blue" {
		t.Fatalf("public display = %q/%q/%q", public.GetDisplayTitle(), public.GetDisplayArtist(), public.GetDisplayAlbum())
	}
	mismatch := m40FindSummary(t, snap, hashMismatch)
	if mismatch.GetDisplayTitle() != "" || mismatch.GetDisplayArtist() != "" || mismatch.GetDisplayAlbum() != "" {
		t.Fatalf("visibility-mismatched manifest leaked: %q/%q/%q", mismatch.GetDisplayTitle(), mismatch.GetDisplayArtist(), mismatch.GetDisplayAlbum())
	}
	missing := m40FindSummary(t, snap, hashMissing)
	if missing.GetDisplayTitle() != "" || missing.GetDisplayArtist() != "" || missing.GetDisplayAlbum() != "" {
		t.Fatalf("missing manifest produced display fields: %q/%q/%q", missing.GetDisplayTitle(), missing.GetDisplayArtist(), missing.GetDisplayAlbum())
	}

	// Existing M17 fields are untouched.
	if private.GetActivePeers() != 1 || private.GetConnectedSeeders() != 1 || private.GetTotalBytes() != 100 || private.GetBottleneck() == "" {
		t.Fatalf("existing summary fields changed: %+v", private)
	}

	if provider.callCount() != 1 {
		t.Fatalf("provider calls = %d, want 1 batch call", provider.callCount())
	}
	requests := provider.requests()
	if len(requests) != 1 || len(requests[0]) != len(entries) {
		t.Fatalf("batch refs = %+v, want %d refs", requests, len(entries))
	}

	cached, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("cached Snapshot: %v", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("cached snapshot re-queried manifests: calls = %d", provider.callCount())
	}
	cachedPrivate := m40FindSummary(t, cached, hashPrivate)
	if cachedPrivate.GetDisplayTitle() != private.GetDisplayTitle() || cachedPrivate.GetDisplayArtist() != private.GetDisplayArtist() {
		t.Fatal("cached display metadata differs from the first snapshot")
	}
}

func TestM40DisplayFieldsBoundedAndRedacted(t *testing.T) {
	t.Parallel()

	infoHash := strings.Repeat("11", 32)
	longRunes := strings.Repeat("a", 121)
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{"absolute path", "/home/user/Music", ""},
		{"windows path", `C:\Users\me`, ""},
		{"home path", "~/Music", ""},
		{"url", "https://example.com/album", ""},
		{"magnet", "magnet:?xt=urn:btih:abc", ""},
		{"file url", "file:///etc/passwd", ""},
		{"nul", "a\x00b", ""},
		{"control", "a\x1fb", ""},
		{"bidi", "a\u202eb", ""},
		{"zero width", "a\u200bb", ""},
		{"too many runes", longRunes, ""},
		{"at rune limit", strings.Repeat("a", 120), strings.Repeat("a", 120)},
		{"too many multibyte runes", strings.Repeat("é", 121), ""},
		{"slash band", "AC/DC", ""},
		{"hex hash", strings.Repeat("ab", 32), ""},
		{"sha256", "sha256:" + strings.Repeat("ab", 32), ""},
		{"uppercase sha256", "SHA256:" + strings.Repeat("AB", 32), ""},
		{"filename", "01 - Song.flac", ""},
		{"encoded slash", "a%2Fb", ""},
		{"whitespace collapse", "  Daft   Punk  ", "Daft Punk"},
		{"unicode", "Café Tacvba", "Café Tacvba"},
		{"empty", "", ""},
		{"spaces only", "   ", ""},
		{"the swarm hash itself", infoHash, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := normalizeDisplayField(tc.input, infoHash); got != tc.want {
				t.Fatalf("normalizeDisplayField(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestM40DisplayFieldsOmitForbiddenValues(t *testing.T) {
	t.Parallel()

	hash := m40HashHex(0x55)
	const secret = "SECRET_PATH_/home/alice/private"
	provider := &fakeSwarmDisplayProvider{manifests: map[storage.SwarmManifestRef]*pbv1.ContentManifest{
		{GroupID: "g-private", InfoHashV2Hex: hash}: {
			InfoHashV2:      m40DecodeHash(t, hash),
			Title:           secret,
			SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			Files: []*pbv1.FileEntry{{
				Tags: map[string]string{"artist": secret, "album": "https://secret.example/album"},
			}},
		},
	}}
	collector := NewCollector(CollectorConfig{
		Data:            fakeSwarmsProvider{entries: []SwarmTelemetryEntry{m40Swarm("g-private", hash, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private")}},
		DisplayMetadata: provider,
	})
	snap, err := collector.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	summary := m40FindSummary(t, snap, hash)
	if summary.GetDisplayTitle() != "" || summary.GetDisplayArtist() != "" || summary.GetDisplayAlbum() != "" {
		t.Fatalf("forbidden values leaked into display fields: %q/%q/%q", summary.GetDisplayTitle(), summary.GetDisplayArtist(), summary.GetDisplayAlbum())
	}
	raw, err := proto.Marshal(snap.ToProto())
	if err != nil {
		t.Fatalf("marshal diagnostics response: %v", err)
	}
	if bytes.Contains(raw, []byte("SECRET_PATH")) || bytes.Contains(raw, []byte("secret.example")) {
		t.Fatal("diagnostics response contains a forbidden display value")
	}
}

func TestM40DisplayMetadataVisibilityMatrix(t *testing.T) {
	t.Parallel()

	hash := m40HashHex(0x66)
	cases := []struct {
		name       string
		groupID    string
		visibility pbv1.SwarmVisibility
		plane      string
		manifest   pbv1.SwarmVisibility
		wantTitle  string
	}{
		{"isolated exact", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "T"},
		{"isolated legacy visibility", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private", pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, "T"},
		{"isolated mismatched manifest", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, ""},
		{"isolated public plane", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "public", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, ""},
		{"hybrid exact", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL, "public", pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL, "T"},
		{"public exact", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, "public", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, "T"},
		{"public isolated manifest", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, "public", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, ""},
		{"unspecified swarm", "g", pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, "private", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, ""},
		{"empty group", "", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manifest := &pbv1.ContentManifest{
				InfoHashV2:      m40DecodeHash(t, hash),
				Title:           "T",
				SwarmVisibility: tc.manifest,
			}
			provider := &fakeSwarmDisplayProvider{manifests: map[storage.SwarmManifestRef]*pbv1.ContentManifest{
				{GroupID: tc.groupID, InfoHashV2Hex: hash}: manifest,
			}}
			collector := NewCollector(CollectorConfig{
				Data:            fakeSwarmsProvider{entries: []SwarmTelemetryEntry{m40Swarm(tc.groupID, hash, tc.visibility, tc.plane)}},
				DisplayMetadata: provider,
			})
			snap, err := collector.Snapshot(context.Background())
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			summary := m40FindSummary(t, snap, hash)
			if summary.GetDisplayTitle() != tc.wantTitle {
				t.Fatalf("display_title = %q, want %q", summary.GetDisplayTitle(), tc.wantTitle)
			}
			if tc.groupID == "" && provider.callCount() != 0 {
				t.Fatalf("ineligible swarm triggered %d provider calls", provider.callCount())
			}
		})
	}
}

func TestM40DisplayMetadataBatchAndCache(t *testing.T) {
	t.Parallel()

	hashOne := m40HashHex(0x71)
	hashTwo := m40HashHex(0x72)
	hashMissing := m40HashHex(0x73)
	entries := []SwarmTelemetryEntry{
		m40Swarm("g", hashOne, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
		m40Swarm("g", hashTwo, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
		m40Swarm("g", hashMissing, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private"),
	}
	provider := &fakeSwarmDisplayProvider{manifests: map[storage.SwarmManifestRef]*pbv1.ContentManifest{
		{GroupID: "g", InfoHashV2Hex: hashOne}: m40Manifest(t, hashOne, "One", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED),
		{GroupID: "g", InfoHashV2Hex: hashTwo}: m40Manifest(t, hashTwo, "Two", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED),
	}}
	collector := NewCollector(CollectorConfig{
		Data:            fakeSwarmsProvider{entries: entries},
		DisplayMetadata: provider,
	})
	ctx := context.Background()

	if _, err := collector.Snapshot(ctx); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("provider calls = %d, want 1", provider.callCount())
	}
	if refs := provider.requests()[0]; len(refs) != 3 {
		t.Fatalf("batch refs = %d, want 3", len(refs))
	}

	// Positive and negative entries are cached, so a poll inside the TTL performs
	// no storage lookup at all.
	if _, err := collector.Snapshot(ctx); err != nil {
		t.Fatalf("cached Snapshot: %v", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("cached poll re-queried manifests: calls = %d", provider.callCount())
	}

	base := time.Now()
	collector.displayCache.now = func() time.Time { return base.Add(31 * time.Second) }
	if _, err := collector.Snapshot(ctx); err != nil {
		t.Fatalf("negative-TTL Snapshot: %v", err)
	}
	if provider.callCount() != 2 {
		t.Fatalf("negative TTL did not refetch: calls = %d", provider.callCount())
	}
	if refs := provider.requests()[1]; len(refs) != 1 || refs[0].InfoHashV2Hex != hashMissing {
		t.Fatalf("negative-TTL refs = %+v, want the missing hash only", refs)
	}

	collector.displayCache.now = func() time.Time { return base.Add(6 * time.Minute) }
	if _, err := collector.Snapshot(ctx); err != nil {
		t.Fatalf("positive-TTL Snapshot: %v", err)
	}
	if provider.callCount() != 3 {
		t.Fatalf("positive TTL did not refetch: calls = %d", provider.callCount())
	}
	if refs := provider.requests()[2]; len(refs) != 3 {
		t.Fatalf("positive-TTL refs = %d, want 3", len(refs))
	}
}

func TestM40DisplayCacheBounded(t *testing.T) {
	t.Parallel()

	cache := newDisplayMetadataCache()
	for i := 0; i < displayCacheCapacity+10; i++ {
		cache.put(storage.SwarmManifestRef{GroupID: "g", InfoHashV2Hex: fmt.Sprintf("%064x", i)}, swarmDisplayMetadata{resolved: true, title: "t"})
	}
	cache.mu.Lock()
	size := len(cache.entries)
	cache.mu.Unlock()
	if size != displayCacheCapacity {
		t.Fatalf("cache size = %d, want %d", size, displayCacheCapacity)
	}
}

func TestM40DisplayMetadataConcurrentSnapshots(t *testing.T) {
	hash := m40HashHex(0x81)
	provider := &fakeSwarmDisplayProvider{manifests: map[storage.SwarmManifestRef]*pbv1.ContentManifest{
		{GroupID: "g", InfoHashV2Hex: hash}: m40Manifest(t, hash, "Concurrent", pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED),
	}}
	collector := NewCollector(CollectorConfig{
		Data:            fakeSwarmsProvider{entries: []SwarmTelemetryEntry{m40Swarm("g", hash, pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, "private")}},
		DisplayMetadata: provider,
	})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				if _, err := collector.Snapshot(context.Background()); err != nil {
					t.Errorf("Snapshot: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
