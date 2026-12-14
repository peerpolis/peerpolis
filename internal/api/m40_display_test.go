package api

import (
	"context"
	"encoding/hex"
	"path/filepath"
	"testing"

	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type m40FakeSwarms struct {
	entries []diag.SwarmTelemetryEntry
}

func (f m40FakeSwarms) SwarmTelemetrySnapshots() []diag.SwarmTelemetryEntry {
	return f.entries
}

// TestM40GetDiagnosticsDisplayFields proves the M40 fields travel from the
// published manifest, through the bounded batch lookup, into the real
// GetDiagnostics response.
func TestM40GetDiagnosticsDisplayFields(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmp := t.TempDir()
	db, err := storage.Open(ctx, filepath.Join(tmp, "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	if err := repo.CreateGroup(ctx, storage.GroupRecord{
		GroupID:   "g-private",
		Name:      "Private group",
		Tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:  1,
		CreatedAt: 1,
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	hash := make([]byte, 32)
	for i := range hash {
		hash[i] = 0x91
	}
	hashHex := hex.EncodeToString(hash)
	payload, err := proto.Marshal(&pbv1.ContentManifest{
		ManifestId:      "man-m40",
		InfoHashV2:      hash,
		Title:           "Discovery",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		Files: []*pbv1.FileEntry{{
			RelativePath: "01 - One More Time.flac",
			Tags:         map[string]string{"artist": "Daft Punk", "album": "Discovery", "title": "One More Time"},
		}},
		CreatedAt: 1,
	})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	inserted, err := repo.InsertGroupEvent(ctx, &pbv1.GroupEvent{
		EventId:   "ev-m40",
		GroupId:   "g-private",
		KeyEpoch:  1,
		Timestamp: 1,
		EventType: "MANIFEST_PUBLISH",
		Payload:   payload,
	}, "user-1")
	if err != nil {
		t.Fatalf("InsertGroupEvent: %v", err)
	}
	if !inserted {
		t.Fatal("manifest event was not inserted")
	}

	collector := diag.NewCollector(diag.CollectorConfig{
		Data: m40FakeSwarms{entries: []diag.SwarmTelemetryEntry{{
			GroupID:          "g-private",
			InfoHashV2Hex:    hashHex,
			Visibility:       pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
			ClientPlane:      "private",
			ActivePeers:      1,
			ConnectedSeeders: 1,
			TotalBytes:       100,
			CompletedBytes:   100,
			Complete:         true,
		}}},
		DisplayMetadata: repo,
	})
	srv := &GRPCServer{diagCollector: collector}

	resp, err := srv.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics: %v", err)
	}
	swarms := resp.GetActiveSwarms()
	if len(swarms) != 1 {
		t.Fatalf("active swarms = %d, want 1", len(swarms))
	}
	swarm := swarms[0]
	if swarm.GetDisplayTitle() != "Discovery" || swarm.GetDisplayArtist() != "Daft Punk" || swarm.GetDisplayAlbum() != "Discovery" {
		t.Fatalf("display = %q/%q/%q", swarm.GetDisplayTitle(), swarm.GetDisplayArtist(), swarm.GetDisplayAlbum())
	}
	if swarm.GetBottleneck() == "" {
		t.Fatal("bottleneck classification was lost")
	}
}

// TestM40SwarmBottleneckSummaryContract freezes the additive wire contract:
// fields 14-16 are plain optional strings, fields 1-13 keep their numbers and
// names, field 17 stays unused, and an old-shaped message decodes with empty
// display values.
func TestM40SwarmBottleneckSummaryContract(t *testing.T) {
	t.Parallel()

	fields := (&pbv1.SwarmBottleneckSummary{}).ProtoReflect().Descriptor().Fields()
	display := map[protoreflect.FieldNumber]protoreflect.Name{
		14: "display_title",
		15: "display_artist",
		16: "display_album",
	}
	for number, name := range display {
		field := fields.ByNumber(number)
		if field == nil {
			t.Fatalf("field %d missing", number)
		}
		if field.Name() != name {
			t.Fatalf("field %d name = %q, want %q", number, field.Name(), name)
		}
		if field.Kind() != protoreflect.StringKind {
			t.Fatalf("field %d kind = %v, want string", number, field.Kind())
		}
		if field.Cardinality() != protoreflect.Optional || field.HasPresence() {
			t.Fatalf("field %d must be a plain proto3 string", number)
		}
	}
	if field := fields.ByNumber(17); field != nil {
		t.Fatalf("field 17 must stay unused in M40, found %q", field.Name())
	}
	if got := fields.Len(); got != 16 {
		t.Fatalf("SwarmBottleneckSummary has %d fields, want 16", got)
	}

	existing := map[protoreflect.FieldNumber]protoreflect.Name{
		1:  "group_id",
		2:  "info_hash_v2_hex",
		3:  "swarm_visibility",
		4:  "client_plane",
		5:  "active_peers",
		6:  "connected_seeders",
		7:  "upload_rate_bps",
		8:  "download_rate_bps",
		9:  "bytes_uploaded",
		10: "bytes_downloaded",
		11: "total_bytes",
		12: "completed_bytes",
		13: "bottleneck",
	}
	for number, name := range existing {
		field := fields.ByNumber(number)
		if field == nil || field.Name() != name {
			t.Fatalf("field %d changed: %+v, want %q", number, field, name)
		}
	}

	old := &pbv1.SwarmBottleneckSummary{GroupId: "g", InfoHashV2Hex: "abc", Bottleneck: "healthy"}
	raw, err := proto.Marshal(old)
	if err != nil {
		t.Fatalf("marshal old summary: %v", err)
	}
	var round pbv1.SwarmBottleneckSummary
	if err := proto.Unmarshal(raw, &round); err != nil {
		t.Fatalf("unmarshal old summary: %v", err)
	}
	if round.GetGroupId() != "g" || round.GetBottleneck() != "healthy" {
		t.Fatalf("old fields lost: %+v", &round)
	}
	if round.GetDisplayTitle() != "" || round.GetDisplayArtist() != "" || round.GetDisplayAlbum() != "" {
		t.Fatalf("old-shaped message produced display values: %q/%q/%q", round.GetDisplayTitle(), round.GetDisplayArtist(), round.GetDisplayAlbum())
	}
}
