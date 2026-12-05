package archive

import (
	"context"
	"errors"
	"strings"
	"testing"
)

const planTestInfoHash = "0123456789abcdef0123456789abcdef01234567"

// planTestProvider returns a provider whose item cache is pre-seeded, so plan
// tests never touch the network.
func planTestProvider(t *testing.T, item Item, cfg RuntimeConfig) *Provider {
	t.Helper()
	provider := NewProvider(nil, func() RuntimeConfig { return cfg }, providerTestLogger())
	provider.cachePut(item)
	return provider
}

func planTestOption(t *testing.T, plan Plan, kind TransportKind) TransportOption {
	t.Helper()
	for _, option := range plan.Options {
		if option.Kind == kind {
			return option
		}
	}
	t.Fatalf("plan is missing %q option: %+v", kind, plan.Options)
	return TransportOption{}
}

func planTestValidAlbumItem() Item {
	files := []File{
		{Name: "a1.flac", Format: "FLAC", SizeBytes: 20000, Source: "original", TorrentFileIndex: 0, Seedable: true},
		{Name: "a2.flac", Format: "FLAC", SizeBytes: 10000, Source: "original", TorrentFileIndex: 1, Seedable: true},
		{Name: "a1.mp3", Format: "VBR MP3", SizeBytes: 3000, Source: "derivative", Original: "a1.flac", TorrentFileIndex: 2, Seedable: true},
	}
	torrent := TorrentInfo{
		Available: true, Valid: true, InfoHash: planTestInfoHash,
		FileCount: 3, TotalBytes: 33000,
		Files: []TorrentFile{
			{Index: 0, Path: "a1.flac", SizeBytes: 20000, Offset: 0},
			{Index: 1, Path: "a2.flac", SizeBytes: 10000, Offset: 20000},
			{Index: 2, Path: "a1.mp3", SizeBytes: 3000, Offset: 30000},
		},
	}
	return Item{
		Identifier: "testitem", Title: "Test Album", MediaType: "audio",
		Files: files, Torrent: torrent, ItemSize: 33000, Zip: ZipInfo{Kind: "none"},
	}
}

func planTestVariantItem() Item {
	files := []File{
		{Name: "track.flac", Format: "FLAC", SizeBytes: 20000, Source: "original", TorrentFileIndex: 0, Seedable: true},
		{Name: "track-vbr.mp3", Format: "VBR MP3", SizeBytes: 4000, Source: "derivative", Original: "track.flac", TorrentFileIndex: 1, Seedable: true},
		{Name: "track-64.mp3", Format: "64Kbps MP3", SizeBytes: 1000, Source: "derivative", Original: "track.flac", TorrentFileIndex: 2, Seedable: true},
	}
	torrent := TorrentInfo{
		Available: true, Valid: true, InfoHash: planTestInfoHash,
		FileCount: 3, TotalBytes: 25000,
		Files: []TorrentFile{
			{Index: 0, Path: "track.flac", SizeBytes: 20000, Offset: 0},
			{Index: 1, Path: "track-vbr.mp3", SizeBytes: 4000, Offset: 20000},
			{Index: 2, Path: "track-64.mp3", SizeBytes: 1000, Offset: 24000},
		},
	}
	return Item{
		Identifier: "variantitem", Title: "Variants", MediaType: "audio",
		Files: files, Torrent: torrent, ItemSize: 25000, Zip: ZipInfo{Kind: "none"},
	}
}

func TestPlanTorrentRecommendedAndBoundary(t *testing.T) {
	item := planTestValidAlbumItem()
	provider := planTestProvider(t, item, providerTestDefaultConfig())
	provider.storeTorrentPieceLength(planTestInfoHash, 16*1024)

	plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if plan.Item.Identifier != item.Identifier || len(plan.Options) != 2 {
		t.Fatalf("plan = %+v", plan)
	}
	torrent := planTestOption(t, plan, TransportTorrent)
	if torrent.FileCount != 2 || torrent.SelectedBytes != 30000 || torrent.BoundaryBytes != 2*16384 {
		t.Fatalf("torrent option sizes = %+v", torrent)
	}
	if torrent.EstimatedBytes != 30000+2*16384 {
		t.Fatalf("torrent estimated = %d, want %d", torrent.EstimatedBytes, 30000+2*16384)
	}
	if !torrent.Seedable || !torrent.RequiresPublicSwarm || torrent.Fallback {
		t.Fatalf("torrent option flags = %+v", torrent)
	}
	if len(torrent.Formats) != 1 || torrent.Formats[0] != "FLAC" {
		t.Fatalf("torrent formats = %+v", torrent.Formats)
	}
	http := planTestOption(t, plan, TransportHTTPFile)
	if !http.Seedable || !http.RequiresPublicSwarm || !http.Fallback {
		t.Fatalf("http option flags = %+v", http)
	}
	if http.SelectedBytes != 30000 || http.FileCount != 2 || http.Reason == "" {
		t.Fatalf("http option = %+v", http)
	}
	if plan.Recommended.Kind != TransportTorrent || !plan.Recommended.Recommended {
		t.Fatalf("recommended = %+v", plan.Recommended)
	}
	if !plan.Options[0].Recommended || plan.Options[1].Recommended {
		t.Fatalf("recommended flag on options = %+v", plan.Options)
	}
	if plan.Options[0].Kind != TransportTorrent || plan.Options[1].Kind != TransportHTTPFile {
		t.Fatalf("option order = %+v", plan.Options)
	}

	// PlanItem is the service-facing entry point and must agree with Plan.
	direct, err := provider.PlanItem(context.Background(), plan.Item, nil, nil, "")
	if err != nil {
		t.Fatalf("PlanItem: %v", err)
	}
	if direct.Recommended.Kind != TransportTorrent {
		t.Fatalf("PlanItem recommended = %+v", direct.Recommended)
	}

	// Without a cached piece length the boundary estimate degrades to zero.
	cold := planTestProvider(t, item, providerTestDefaultConfig())
	coldPlan, err := cold.Plan(context.Background(), item.Identifier, nil, nil, "")
	if err != nil {
		t.Fatalf("Plan without piece length: %v", err)
	}
	if got := planTestOption(t, coldPlan, TransportTorrent); got.BoundaryBytes != 0 {
		t.Fatalf("boundary without piece length = %d, want 0", got.BoundaryBytes)
	}
}

func TestPlanQualitySelectsFormatFamily(t *testing.T) {
	item := planTestVariantItem()
	provider := planTestProvider(t, item, providerTestDefaultConfig())
	provider.storeTorrentPieceLength(planTestInfoHash, 16*1024)

	cases := []struct {
		quality     string
		wantFormat  string
		wantQuality string
	}{
		{"", "FLAC", "auto"},
		{"lossless", "FLAC", "lossless"},
		{"balanced", "VBR MP3", "balanced"},
		{"fastest", "64Kbps MP3", "fastest"},
	}
	for _, tc := range cases {
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, tc.quality)
		if err != nil {
			t.Fatalf("Plan quality %q: %v", tc.quality, err)
		}
		torrent := planTestOption(t, plan, TransportTorrent)
		if torrent.FileCount != 1 || len(torrent.Formats) != 1 || torrent.Formats[0] != tc.wantFormat {
			t.Fatalf("quality %q formats = %+v files %d, want %q", tc.quality, torrent.Formats, torrent.FileCount, tc.wantFormat)
		}
		if torrent.Quality != tc.wantQuality {
			t.Fatalf("quality label = %q, want %q", torrent.Quality, tc.wantQuality)
		}
	}

	// A format filter narrows the family, then the quality chooses a variant.
	plan, err := provider.Plan(context.Background(), item.Identifier, nil, []string{"mp3"}, "")
	if err != nil {
		t.Fatalf("Plan formats filter: %v", err)
	}
	torrent := planTestOption(t, plan, TransportTorrent)
	if len(torrent.Formats) != 1 || torrent.Formats[0] != "VBR MP3" {
		t.Fatalf("format-filtered selection = %+v", torrent.Formats)
	}
}

func TestPlanNoTorrentRecommendsHTTPFallback(t *testing.T) {
	cfg := RuntimeConfig{HTTPFallback: true, SeedHTTPMatched: true}

	t.Run("album uploader zip", func(t *testing.T) {
		item := planTestValidAlbumItem()
		item.Torrent = TorrentInfo{}
		item.Zip = ZipInfo{Available: true, Kind: "uploader", Formats: []string{"ZIP"}}
		item.Files = append(item.Files, File{Name: "album.zip", Format: "ZIP", SizeBytes: 50000})
		item.ItemSize = 80000
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if len(plan.Options) != 2 {
			t.Fatalf("options = %+v", plan.Options)
		}
		if plan.Recommended.Kind != TransportHTTPZip {
			t.Fatalf("recommended = %+v", plan.Recommended)
		}
		zip := planTestOption(t, plan, TransportHTTPZip)
		if zip.EstimatedBytes != 80000 || zip.SelectedBytes != 30000 || zip.FileCount != 2 {
			t.Fatalf("zip option = %+v", zip)
		}
		http := planTestOption(t, plan, TransportHTTPFile)
		if !http.Fallback || http.Seedable {
			t.Fatalf("http fallback option = %+v", http)
		}
		if http.Reason != "no_torrent" {
			t.Fatalf("http fallback reason = %q", http.Reason)
		}
	})

	t.Run("album compress zip", func(t *testing.T) {
		item := planTestValidAlbumItem()
		item.Torrent = TorrentInfo{}
		item.Zip = ZipInfo{Available: true, Kind: "compress", Formats: []string{"FLAC"}}
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if plan.Recommended.Kind != TransportHTTPZip {
			t.Fatalf("recommended = %+v", plan.Recommended)
		}
		if got := planTestOption(t, plan, TransportHTTPZip).Reason; got == "" {
			t.Fatal("compress zip reason is empty")
		}
	})

	t.Run("single file without zip", func(t *testing.T) {
		item := Item{
			Identifier: "singleitem",
			Files:      []File{{Name: "one.mp3", Format: "VBR MP3", SizeBytes: 4000}},
			Zip:        ZipInfo{Kind: "none"},
		}
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if len(plan.Options) != 1 || plan.Recommended.Kind != TransportHTTPFile {
			t.Fatalf("plan = %+v", plan)
		}
		if plan.Options[0].Formats[0] != "VBR MP3" {
			t.Fatalf("formats = %+v", plan.Options[0].Formats)
		}
	})

	t.Run("multi file without zip", func(t *testing.T) {
		item := planTestValidAlbumItem()
		item.Torrent = TorrentInfo{}
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if len(plan.Options) != 1 || plan.Recommended.Kind != TransportHTTPFile {
			t.Fatalf("plan = %+v", plan)
		}
		if plan.Options[0].FileCount != 2 {
			t.Fatalf("file count = %d, want 2", plan.Options[0].FileCount)
		}
	})
}

func TestPlanTransportConfigOverride(t *testing.T) {
	newItem := func() Item {
		item := planTestValidAlbumItem()
		item.Zip = ZipInfo{Available: true, Kind: "uploader", Formats: []string{"ZIP"}}
		item.Files = append(item.Files, File{Name: "album.zip", Format: "ZIP", SizeBytes: 5000, TorrentFileIndex: 3, Seedable: true})
		item.Torrent.Files = append(item.Torrent.Files, TorrentFile{Index: 3, Path: "album.zip", SizeBytes: 5000, Offset: 33000})
		item.Torrent.FileCount = 4
		item.Torrent.TotalBytes = 38000
		item.ItemSize = 38000
		return item
	}

	cases := []struct {
		name        string
		transport   string
		wantKind    TransportKind
		wantTracker TransportKind
	}{
		{"torrent", "torrent", TransportTorrent, TransportHTTPZip},
		{"auto", "auto", TransportTorrent, TransportHTTPZip},
		{"empty defaults to auto", "", TransportTorrent, TransportHTTPZip},
		{"http zip", "http_zip", TransportHTTPZip, TransportHTTPFile},
		{"http file", "http_file", TransportHTTPFile, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := providerTestDefaultConfig()
			cfg.DefaultTransport = tc.transport
			item := newItem()
			provider := planTestProvider(t, item, cfg)
			plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			if plan.Recommended.Kind != tc.wantKind {
				t.Fatalf("recommended = %q, want %q", plan.Recommended.Kind, tc.wantKind)
			}
			for _, option := range plan.Options {
				if option.Kind == tc.wantTracker && !option.Fallback {
					t.Fatalf("%q option is not marked fallback: %+v", tc.wantTracker, plan.Options)
				}
				if option.Kind != tc.wantTracker && option.Fallback {
					t.Fatalf("%q option wrongly marked fallback: %+v", option.Kind, plan.Options)
				}
			}
			// The torrent option remains available even when a config override
			// recommends HTTP.
			if tc.wantKind != TransportTorrent {
				if _, ok := func() (TransportOption, bool) {
					for _, option := range plan.Options {
						if option.Kind == TransportTorrent {
							return option, true
						}
					}
					return TransportOption{}, false
				}(); !ok {
					t.Fatalf("torrent option missing from override plan: %+v", plan.Options)
				}
			}
		})
	}

	t.Run("torrent config without valid torrent", func(t *testing.T) {
		item := newItem()
		item.Torrent = TorrentInfo{Available: true, Valid: false, Stale: true}
		cfg := providerTestDefaultConfig()
		cfg.DefaultTransport = "torrent"
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		if plan.Recommended.Kind != TransportHTTPZip {
			t.Fatalf("recommended = %+v", plan.Recommended)
		}
	})
}

func TestPlanSeedabilityGating(t *testing.T) {
	t.Run("matched seeding disabled", func(t *testing.T) {
		item := planTestValidAlbumItem()
		cfg := providerTestDefaultConfig()
		cfg.SeedHTTPMatched = false
		provider := planTestProvider(t, item, cfg)
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		http := planTestOption(t, plan, TransportHTTPFile)
		if http.Seedable || http.RequiresPublicSwarm || http.Reason != "matched_http_seeding_disabled" {
			t.Fatalf("http option = %+v", http)
		}
		if !planTestOption(t, plan, TransportTorrent).Seedable {
			t.Fatal("torrent transport must stay seedable")
		}
	})

	t.Run("matched seeding enabled", func(t *testing.T) {
		item := planTestValidAlbumItem()
		provider := planTestProvider(t, item, providerTestDefaultConfig())
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		http := planTestOption(t, plan, TransportHTTPFile)
		if !http.Seedable || !http.RequiresPublicSwarm || http.Reason == "" {
			t.Fatalf("http option = %+v", http)
		}
	})

	t.Run("uploader zip seedable only when torrent mapped", func(t *testing.T) {
		item := planTestValidAlbumItem()
		item.Zip = ZipInfo{Available: true, Kind: "uploader", Formats: []string{"ZIP"}}
		item.Files = append(item.Files, File{Name: "album.zip", Format: "ZIP", SizeBytes: 5000, TorrentFileIndex: 3, Seedable: true})
		item.Torrent.Files = append(item.Torrent.Files, TorrentFile{Index: 3, Path: "album.zip", SizeBytes: 5000, Offset: 33000})
		item.Torrent.FileCount = 4
		item.Torrent.TotalBytes = 38000
		provider := planTestProvider(t, item, providerTestDefaultConfig())
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		zip := planTestOption(t, plan, TransportHTTPZip)
		if !zip.Seedable || zip.Reason == "" {
			t.Fatalf("zip option = %+v", zip)
		}

		cfg := providerTestDefaultConfig()
		cfg.SeedHTTPMatched = false
		provider = planTestProvider(t, item, cfg)
		plan, err = provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan disabled: %v", err)
		}
		zip = planTestOption(t, plan, TransportHTTPZip)
		if zip.Seedable || zip.Reason != "matched_http_seeding_disabled" {
			t.Fatalf("disabled zip option = %+v", zip)
		}
	})

	t.Run("stale torrent", func(t *testing.T) {
		item := Item{
			Identifier: "staleplan",
			Files: []File{{
				Name: "a1.flac", Format: "FLAC", SizeBytes: 4000,
				TorrentFileIndex: -1, SeedabilityReason: "stale_torrent",
			}},
			Torrent: TorrentInfo{Available: true, Valid: false, Stale: true, InfoHash: planTestInfoHash},
			Zip:     ZipInfo{Kind: "none"},
		}
		provider := planTestProvider(t, item, providerTestDefaultConfig())
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		for _, option := range plan.Options {
			if option.Kind == TransportTorrent {
				t.Fatalf("stale torrent must not offer a torrent option: %+v", plan.Options)
			}
		}
		http := planTestOption(t, plan, TransportHTTPFile)
		if http.Seedable || http.Reason != "stale_torrent" {
			t.Fatalf("http option = %+v", http)
		}
	})

	t.Run("missing torrent", func(t *testing.T) {
		item := Item{
			Identifier: "notorrentplan",
			Files: []File{{
				Name: "a1.flac", Format: "FLAC", SizeBytes: 4000,
				TorrentFileIndex: -1, SeedabilityReason: "no_torrent",
			}},
			Zip: ZipInfo{Kind: "none"},
		}
		provider := planTestProvider(t, item, providerTestDefaultConfig())
		plan, err := provider.Plan(context.Background(), item.Identifier, nil, nil, "")
		if err != nil {
			t.Fatalf("Plan: %v", err)
		}
		http := planTestOption(t, plan, TransportHTTPFile)
		if http.Seedable || http.Reason != "no_torrent" {
			t.Fatalf("http option = %+v", http)
		}
	})
}

func TestPlanSelectionFilters(t *testing.T) {
	item := planTestValidAlbumItem()
	provider := planTestProvider(t, item, providerTestDefaultConfig())

	cases := []struct {
		name      string
		fileNames []string
		formats   []string
		wantNames []string
	}{
		{"single file name", []string{"a1.flac"}, nil, []string{"a1.flac"}},
		{"second file name", []string{"a2.flac"}, nil, []string{"a2.flac"}},
		{"format flac", nil, []string{"FLAC"}, []string{"a1.flac", "a2.flac"}},
		{"format mp3", nil, []string{"mp3"}, []string{"a1.mp3"}},
		{"file and format agree", []string{"a1.flac"}, []string{"flac"}, []string{"a1.flac"}},
		{"multiple families prefer lossless", nil, []string{"flac", "mp3"}, []string{"a1.flac", "a2.flac"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := provider.Plan(context.Background(), item.Identifier, tc.fileNames, tc.formats, "")
			if err != nil {
				t.Fatalf("Plan: %v", err)
			}
			option, ok := func() (TransportOption, bool) {
				for _, candidate := range plan.Options {
					if candidate.Kind == TransportHTTPFile {
						return candidate, true
					}
				}
				return TransportOption{}, false
			}()
			if !ok {
				t.Fatalf("plan has no HTTP option: %+v", plan.Options)
			}
			if option.FileCount != len(tc.wantNames) {
				t.Fatalf("selected file count = %d, want %d", option.FileCount, len(tc.wantNames))
			}
		})
	}

	missing := []struct {
		name      string
		fileNames []string
		formats   []string
	}{
		{"missing file", []string{"missing.flac"}, nil},
		{"missing format", nil, []string{"nothing"}},
		{"contradictory filters", []string{"a1.flac"}, []string{"mp3"}},
	}
	for _, tc := range missing {
		t.Run(tc.name, func(t *testing.T) {
			_, err := provider.Plan(context.Background(), item.Identifier, tc.fileNames, tc.formats, "")
			if !errors.Is(err, errNoCandidates) {
				t.Fatalf("Plan error = %v, want errNoCandidates", err)
			}
		})
	}

	empty := Item{Identifier: "emptyplan", Zip: ZipInfo{Kind: "none"}}
	emptyProvider := planTestProvider(t, empty, providerTestDefaultConfig())
	if _, err := emptyProvider.Plan(context.Background(), empty.Identifier, nil, nil, ""); !errors.Is(err, errNoCandidates) {
		t.Fatalf("empty item Plan error = %v, want errNoCandidates", err)
	}
}

func TestPlanUsesNoNetwork(t *testing.T) {
	fixture, server := newProviderTestServer(t)
	const id = "plannoitem"
	providerTestPublishItem(t, fixture, id, []providerTestTorrentFile{
		{Path: "01.flac", Content: strings.Repeat("q", 9000)},
		{Path: "02.flac", Content: strings.Repeat("r", 9000)},
	})
	provider := providerTestProvider(t, server, providerTestDefaultConfig())
	ctx := context.Background()
	item, err := provider.GetItem(ctx, id)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	before := fixture.requestCount()
	plan, err := provider.Plan(ctx, id, nil, nil, "lossless")
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	if after := fixture.requestCount(); after != before {
		t.Fatalf("Plan made %d network requests, want 0", after-before)
	}
	if plan.Recommended.Kind != TransportTorrent || !plan.Recommended.Seedable {
		t.Fatalf("recommended = %+v", plan.Recommended)
	}
	if plan.Recommended.BoundaryBytes <= 0 {
		t.Fatalf("expected a boundary estimate, got %+v", plan.Recommended)
	}
	if len(plan.Options) != 3 {
		t.Fatalf("options = %+v", plan.Options)
	}
	if plan.Item.Identifier != id || len(item.Files) != 4 {
		t.Fatalf("item = %+v", plan.Item)
	}
}
