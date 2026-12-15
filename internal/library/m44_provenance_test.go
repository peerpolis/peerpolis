package library

import (
	"context"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestM44LibraryProvenancePersistedAndSanitized(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newLibFixture(t)

	item := f.promote("track.flac", []byte("m44 provenance track bytes"),
		TrackMeta{Artist: "Artist", AlbumArtist: "Artist", Album: "Album", Title: "Track", TrackNo: 1, Year: 2024},
		Source{Kind: OriginExternal, TorrentName: "Release", RelPath: "track.flac"})

	longName := strings.Repeat("é", 160)
	hint := ProvenanceHint{
		ProviderKind:   "  Torznab ",
		ProviderName:   "  RuTracker https://tracker.example/announce?passkey=SECRET " + longName,
		Delivery:       "Swarm",
		DebridProvider: "Real-Debrid?apikey=LEAK token=MORE",
		ReleaseTitle:   "Best\x07 Album /home/alice/private/file.flac https://example.com/x?token=abc C:\\Users\\bob\\x.flac magnet:?xt=urn:btih:deadbeef token=leak passkey=leak2",
	}
	if err := f.svc.UpsertProvenance(ctx, item.ContentID, hint); err != nil {
		t.Fatalf("UpsertProvenance: %v", err)
	}
	got, ok, err := f.svc.GetProvenance(ctx, item.ContentID)
	if err != nil || !ok {
		t.Fatalf("GetProvenance: ok=%t err=%v", ok, err)
	}
	if got.ProviderKind != "torznab" || got.Delivery != "swarm" {
		t.Fatalf("normalized provider = %+v", got)
	}
	if !strings.HasPrefix(got.ProviderName, "RuTracker") {
		t.Fatalf("sanitized provider_name = %q", got.ProviderName)
	}
	if utf8.RuneCountInString(got.ProviderName) > 128 {
		t.Fatalf("provider_name exceeds 128 runes: %d", utf8.RuneCountInString(got.ProviderName))
	}
	if got.DebridProvider != "Real-Debrid" {
		t.Fatalf("sanitized debrid_provider = %q", got.DebridProvider)
	}
	if got.ReleaseTitle != "Best Album" {
		t.Fatalf("sanitized release_title = %q, want %q", got.ReleaseTitle, "Best Album")
	}
	for _, field := range []string{got.ProviderName, got.DebridProvider, got.ReleaseTitle} {
		lower := strings.ToLower(field)
		for _, leak := range []string{"http://", "https://", "magnet:", "file://", "passkey=", "apikey=", "token=", "/home/", "/users/", `c:\`, `\\`, "secret", "leak", "\x07"} {
			if strings.Contains(lower, leak) {
				t.Fatalf("provenance field %q leaked %q", field, leak)
			}
		}
	}

	// Long values are truncated to the documented rune caps.
	longHint := ProvenanceHint{
		ProviderKind: "debrid", ProviderName: strings.Repeat("a", 300),
		Delivery: "debrid", DebridProvider: strings.Repeat("b", 300),
		ReleaseTitle: strings.Repeat("c", 400),
	}
	if err := f.svc.UpsertProvenance(ctx, item.ContentID, longHint); err != nil {
		t.Fatalf("UpsertProvenance long: %v", err)
	}
	got, _, _ = f.svc.GetProvenance(ctx, item.ContentID)
	if !strings.HasPrefix(got.ProviderName, "RuTracker") || got.ProviderKind != "torznab" {
		t.Fatalf("known provider downgraded by generic/long hint: %+v", got)
	}

	// A downgrade hint with generic/empty values never erases a known provider.
	if err := f.svc.UpsertProvenance(ctx, item.ContentID, ProvenanceHint{ProviderKind: "local", ProviderName: "Local Library", Delivery: "direct"}); err != nil {
		t.Fatalf("UpsertProvenance downgrade: %v", err)
	}
	got, _, _ = f.svc.GetProvenance(ctx, item.ContentID)
	if got.ProviderKind != "torznab" || !strings.HasPrefix(got.ProviderName, "RuTracker") {
		t.Fatalf("downgrade overwrote known provenance: %+v", got)
	}

	// Restart simulation: a fresh Service over the same DB/root returns the
	// persisted provenance and item fields.
	store2, err := NewStore(f.db)
	if err != nil {
		t.Fatalf("NewStore restart: %v", err)
	}
	svc2, err := New(f.root, store2, Options{
		StoreUUID:  "test-store-uuid",
		Clock:      time.Now,
		StagingTTL: 24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("New restart: %v", err)
	}
	resolved, abs, present, err := svc2.Resolve(ctx, Key{ContentID: item.ContentID})
	if err != nil || !present || abs == "" || resolved == nil || resolved.Provenance == nil {
		t.Fatalf("resolve after restart: item=%+v present=%t err=%v", resolved, present, err)
	}
	if resolved.Provenance.ProviderKind != "torznab" || !strings.HasPrefix(resolved.Provenance.ProviderName, "RuTracker") {
		t.Fatalf("provenance after restart = %+v", resolved.Provenance)
	}

	// Generic -> specific upgrade works on a second content item.
	escalate := f.promote("escalate.flac", []byte("m44 escalate track bytes"),
		TrackMeta{Artist: "Artist2", AlbumArtist: "Artist2", Album: "Album2", Title: "Escalated", TrackNo: 1, Year: 2024},
		Source{Kind: OriginLegacyImport, TorrentName: "Legacy", RelPath: "escalate.flac"})
	if err := f.svc.UpsertProvenance(ctx, escalate.ContentID, ProvenanceHint{ProviderKind: "local", ProviderName: "Local Library", Delivery: "direct"}); err != nil {
		t.Fatalf("generic provenance: %v", err)
	}
	if err := f.svc.UpsertProvenance(ctx, escalate.ContentID, ProvenanceHint{
		ProviderKind: "debrid", ProviderName: "Real-Debrid", Delivery: "debrid",
		DebridProvider: "Real-Debrid", ReleaseTitle: "Escalated Release",
	}); err != nil {
		t.Fatalf("specific provenance: %v", err)
	}
	esc, _, _ := f.svc.GetProvenance(ctx, escalate.ContentID)
	if esc.ProviderKind != "debrid" || esc.ProviderName != "Real-Debrid" || esc.DebridProvider != "Real-Debrid" {
		t.Fatalf("generic provenance did not upgrade: %+v", esc)
	}

	// Record quality/seed stats and verify GetSourceStats aggregation + redaction.
	it1, _ := f.svc.Store().GetItemByContentID(ctx, item.ContentID)
	it1.Codec = "FLAC"
	it1.BitrateKbps = 900
	it1.SampleRateHz = 96000
	it1.BitDepth = 24
	if err := f.svc.Store().UpsertItem(ctx, *it1); err != nil {
		t.Fatalf("update item quality: %v", err)
	}
	it2, _ := f.svc.Store().GetItemByContentID(ctx, escalate.ContentID)
	it2.Codec = "OPUS"
	it2.BitrateKbps = 160
	it2.SampleRateHz = 48000
	it2.BitDepth = 16
	if err := f.svc.Store().UpsertItem(ctx, *it2); err != nil {
		t.Fatalf("update item2 quality: %v", err)
	}
	infoHash := strings.Repeat("ab", 20)
	if err := f.svc.UpsertSeedLink(ctx, SeedLink{
		ContentID: item.ContentID, InfoHash: infoHash, FileIndex: 0,
		TorrentRelPath: "track.flac", FileSize: int64(len([]byte("m44 provenance track bytes"))),
		Origin: "external", Enabled: true, UploadedBytes: 4096, SeedSeconds: 12,
	}); err != nil {
		t.Fatalf("UpsertSeedLink: %v", err)
	}
	f.svc.SetSeedActivityProvider(func(hash string) bool { return hash == infoHash })
	if err := f.svc.AddSeedLinkProgress(ctx, infoHash, 1024, 3, time.Now().Unix()); err != nil {
		t.Fatalf("AddSeedLinkProgress: %v", err)
	}
	resolved, _, _, err = f.svc.Resolve(ctx, Key{ContentID: item.ContentID})
	if err != nil || resolved == nil {
		t.Fatalf("resolve with seed link: %v", err)
	}
	if !resolved.SeedingActive || resolved.SeedLinksCount != 1 || resolved.UploadedBytes != 5120 {
		t.Fatalf("item seeding stats = active=%t count=%d uploaded=%d", resolved.SeedingActive, resolved.SeedLinksCount, resolved.UploadedBytes)
	}

	stats, err := f.svc.GetSourceStats(ctx)
	if err != nil {
		t.Fatalf("GetSourceStats: %v", err)
	}
	if stats.TotalTracks != 2 || stats.KnownProvenanceTracks != 2 || stats.UnknownProvenanceTracks != 0 {
		t.Fatalf("source totals = %+v", stats)
	}
	if stats.TotalSeedingTracks != 1 || stats.TotalUploadedBytes != 5120 {
		t.Fatalf("seeding totals = %+v", stats)
	}
	var foundTorznab, foundDebrid bool
	for _, src := range stats.Sources {
		switch src.ProviderKind {
		case "torznab":
			foundTorznab = true
			if !strings.HasPrefix(src.ProviderName, "RuTracker") || src.Delivery != "swarm" || src.TrackCount != 1 {
				t.Fatalf("torznab source = %+v", src)
			}
			if src.LosslessTracks != 1 || src.LossyTracks != 0 || src.HiResTracks != 1 ||
				src.AvgBitrateKbps != 900 || src.DominantCodec != "FLAC" {
				t.Fatalf("torznab quality stats = %+v", src)
			}
			if src.SeedingTracks != 1 || src.UploadedBytes != 5120 {
				t.Fatalf("torznab seeding stats = %+v", src)
			}
		case "debrid":
			foundDebrid = true
			if src.ProviderName != "Real-Debrid" || src.DebridProvider != "Real-Debrid" ||
				src.TrackCount != 1 || src.LosslessTracks != 0 || src.LossyTracks != 1 ||
				src.HiResTracks != 0 || src.AvgBitrateKbps != 160 || src.DominantCodec != "OPUS" {
				t.Fatalf("debrid source = %+v", src)
			}
		}
	}
	if !foundTorznab || !foundDebrid {
		t.Fatalf("missing source entries: %+v", stats.Sources)
	}

	// Unsupported path / malformed link values are rejected rather than persisted.
	if err := f.svc.UpsertSeedLink(ctx, SeedLink{
		ContentID: item.ContentID, InfoHash: infoHash, FileIndex: 1,
		TorrentRelPath: "../escape.flac", FileSize: 10, Origin: "external", Enabled: true,
	}); err == nil {
		t.Fatal("unsafe seed link path accepted")
	}

	// Deleting the content item cascades provenance and seed links.
	if _, err := f.svc.DeleteContentIfUnreferenced(ctx, item.ContentID); err != nil {
		t.Fatalf("DeleteContentIfUnreferenced: %v", err)
	}
	links, err := f.svc.ListActiveSeedLinks(ctx)
	if err != nil {
		t.Fatalf("ListActiveSeedLinks: %v", err)
	}
	for _, l := range links {
		if l.ContentID == item.ContentID {
			t.Fatalf("seed link survived item deletion: %+v", l)
		}
	}
}
