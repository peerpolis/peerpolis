package control

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M42: the published inventory is bounded, sanitized and selected
// deterministically (latest per device, expiry, revoked devices omitted).

func m42ValidInventory() *pbv1.LibraryInventoryStateV1 {
	return &pbv1.LibraryInventoryStateV1{
		Entries: []*pbv1.LibraryInventoryEntryV1{{
			TrackKey:       "track:artist|song",
			RecordingMbid:  "11111111-1111-1111-1111-111111111111",
			Title:          "Song",
			Artist:         "Artist",
			Album:          "Album",
			ContentId:      "sha256:" + strings.Repeat("ab", 32),
			SizeBytes:      42_000_000,
			Codec:          "FLAC",
			BitrateKbps:    900,
			SampleRateHz:   96_000,
			BitDepth:       24,
			Channels:       2,
			PinKind:        "deliberate",
			VersionCount:   2,
			VerifiedAtUnix: 1_760_000_000,
		}},
		TotalTracks: 1,
		TotalBytes:  42_000_000,
	}
}

func TestM42LibraryInventoryValidation(t *testing.T) {
	if err := ValidateLibraryInventoryState(m42ValidInventory()); err != nil {
		t.Fatalf("valid inventory rejected: %v", err)
	}
	tooMany := m42ValidInventory()
	tooMany.Entries = make([]*pbv1.LibraryInventoryEntryV1, libraryInventoryMaxEntries+1)
	for i := range tooMany.Entries {
		tooMany.Entries[i] = &pbv1.LibraryInventoryEntryV1{TrackKey: "track:" + strings.Repeat("x", 8)}
	}

	cases := map[string]*pbv1.LibraryInventoryStateV1{
		"nil":               nil,
		"entry too many":    tooMany,
		"empty track key":   {Entries: []*pbv1.LibraryInventoryEntryV1{{}}},
		"long track key":    {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "track:" + strings.Repeat("a", libraryInventoryMaxTrackKey)}}},
		"url title":         {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", Title: "https://example.test/x"}}},
		"path title":        {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", Title: "/home/user/music"}}},
		"magnet album":      {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", Album: "magnet:?xt=urn:btih:x"}}},
		"bad content id":    {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", ContentId: "sha256:zz"}}},
		"bad pin kind":      {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", PinKind: "seed"}}},
		"channels":          {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", Channels: libraryInventoryMaxChannels + 1}}},
		"versions":          {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", VersionCount: libraryInventoryMaxVersions + 1}}},
		"huge total":        {TotalBytes: 1 << 63},
		"control character": {Entries: []*pbv1.LibraryInventoryEntryV1{{TrackKey: "k", Title: "bad\x01title"}}},
	}
	for name, state := range cases {
		if err := ValidateLibraryInventoryState(state); !errors.Is(err, ErrLibraryInventoryInvalid) {
			t.Fatalf("%s: err = %v, want ErrLibraryInventoryInvalid", name, err)
		}
	}

	duplicate := m42ValidInventory()
	duplicate.Entries = append(duplicate.Entries, proto.Clone(duplicate.Entries[0]).(*pbv1.LibraryInventoryEntryV1))
	if err := ValidateLibraryInventoryState(duplicate); !errors.Is(err, ErrLibraryInventoryInvalid) {
		t.Fatalf("duplicate track key accepted: %v", err)
	}

	// A full-size snapshot must still fit the payload cap.
	big := m42ValidInventory()
	big.Entries = make([]*pbv1.LibraryInventoryEntryV1, 0, libraryInventoryMaxEntries)
	for i := 0; i < libraryInventoryMaxEntries; i++ {
		big.Entries = append(big.Entries, &pbv1.LibraryInventoryEntryV1{
			TrackKey: fmt.Sprintf("track:%04d-%s", i, strings.Repeat("a", 40)),
			Title:    strings.Repeat("t", 60), Artist: strings.Repeat("a", 60), Album: strings.Repeat("b", 60),
			SizeBytes: 1, PinKind: "prefetch",
		})
	}
	if proto.Size(big) > libraryInventoryMaxPayload {
		t.Fatalf("fixture unexpectedly exceeds the payload cap: %d", proto.Size(big))
	}
	if err := ValidateLibraryInventoryState(big); err != nil {
		t.Fatalf("bounded fixture rejected: %v", err)
	}
}

func TestM42LibraryInventoryLatestPerDeviceAndExpiry(t *testing.T) {
	now := time.Now()
	old := now.Add(-2 * libraryInventoryDefaultMaxAge)
	states := []*pbv1.LibraryInventoryStateV1{
		{DeviceId: "dev-a", UpdatedAtMs: old.UnixMilli(), Revision: 1, TotalTracks: 9},
		{DeviceId: "dev-a", UpdatedAtMs: now.Add(-time.Hour).UnixMilli(), Revision: 2, TotalTracks: 3},
		{DeviceId: "dev-b", UpdatedAtMs: now.Add(-time.Minute).UnixMilli(), Revision: 1, TotalTracks: 5},
		{DeviceId: "dev-c", UpdatedAtMs: now.Add(-40 * 24 * time.Hour).UnixMilli(), Revision: 1, TotalTracks: 7},
	}
	got := SelectLatestLibraryInventoryStates(states, nil, now, libraryInventoryDefaultMaxAge)
	if len(got) != 2 {
		t.Fatalf("selected %d states, want 2 (expired dropped)", len(got))
	}
	if got[0].GetDeviceId() != "dev-b" || got[1].GetTotalTracks() != 3 {
		t.Fatalf("order/selection = %s/%d", got[0].GetDeviceId(), got[1].GetTotalTracks())
	}
}

func TestM42LibraryInventoryRevokedDeviceOmitted(t *testing.T) {
	now := time.Now()
	states := []*pbv1.LibraryInventoryStateV1{
		{DeviceId: "dev-ok", UpdatedAtMs: now.UnixMilli(), Revision: 1},
		{DeviceId: "dev-revoked", UpdatedAtMs: now.UnixMilli(), Revision: 1},
	}
	got := SelectLatestLibraryInventoryStates(states, map[string]bool{"dev-revoked": true}, now, libraryInventoryDefaultMaxAge)
	if len(got) != 1 || got[0].GetDeviceId() != "dev-ok" {
		t.Fatalf("revoked device not omitted: %+v", got)
	}
}

func TestM42LibraryInventoryNoSecretsInPayload(t *testing.T) {
	state := m42ValidInventory()
	state.DeviceId = "dev-a"
	state.DeviceName = "Laptop"
	payload, err := proto.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	text := string(payload)
	for _, forbidden := range []string{"http://", "https://", "/home/", "Bearer ", "magnet:", "file://", "info_hash"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("payload leaked %q", forbidden)
		}
	}
}
