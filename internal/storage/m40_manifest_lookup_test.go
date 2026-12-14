package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func m40Hash(seed byte) []byte {
	hash := make([]byte, 32)
	for i := range hash {
		hash[i] = seed
	}
	return hash
}

func m40Hex(hash []byte) string { return hex.EncodeToString(hash) }

func m40CreateGroup(t *testing.T, repo *Repository, groupID string) {
	t.Helper()
	if err := repo.CreateGroup(context.Background(), GroupRecord{
		GroupID:   groupID,
		Name:      groupID,
		Tier:      pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:  1,
		CreatedAt: 1,
	}); err != nil {
		t.Fatalf("CreateGroup(%s): %v", groupID, err)
	}
}

func m40InsertEvent(t *testing.T, repo *Repository, groupID, eventID, eventType string, payload []byte, timestamp int64) {
	t.Helper()
	inserted, err := repo.InsertGroupEvent(context.Background(), &pbv1.GroupEvent{
		EventId:   eventID,
		GroupId:   groupID,
		KeyEpoch:  1,
		Timestamp: timestamp,
		EventType: eventType,
		Payload:   payload,
	}, "user-1")
	if err != nil {
		t.Fatalf("InsertGroupEvent(%s): %v", eventID, err)
	}
	if !inserted {
		t.Fatalf("InsertGroupEvent(%s): event already present", eventID)
	}
}

func m40ManifestPayload(t *testing.T, manifestID string, hash []byte, title string, files ...*pbv1.FileEntry) []byte {
	t.Helper()
	raw, err := proto.Marshal(&pbv1.ContentManifest{
		ManifestId: manifestID,
		InfoHashV2: hash,
		Title:      title,
		Files:      files,
		CreatedAt:  1,
	})
	if err != nil {
		t.Fatalf("marshal manifest %s: %v", manifestID, err)
	}
	return raw
}

func TestM40ManifestBatchLookup(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	repo, _ := openTestRepo(t)
	m40CreateGroup(t, repo, "g1")
	m40CreateGroup(t, repo, "g2")

	hashA := m40Hash(0xa1)
	hashB := m40Hash(0xb2)
	hashC := m40Hash(0xc3)
	hashMissing := m40Hash(0xd4)

	fileA := &pbv1.FileEntry{
		RelativePath: "01 - One More Time.flac",
		Tags:         map[string]string{"artist": "Daft Punk", "album": "Discovery", "title": "One More Time"},
	}
	m40InsertEvent(t, repo, "g1", "ev-a", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-a", hashA, "Discovery", fileA), 100)
	m40InsertEvent(t, repo, "g2", "ev-b", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-b", hashB, "Kind of Blue"), 100)

	releasePayload, err := proto.Marshal(&pbv1.ChannelReleaseEvent{
		ReleaseId: "rel-c",
		ChannelId: "ch-1",
		Manifest:  &pbv1.ContentManifest{ManifestId: "man-c", InfoHashV2: hashC, Title: "Channel Album"},
	})
	if err != nil {
		t.Fatalf("marshal channel release: %v", err)
	}
	m40InsertEvent(t, repo, "g1", "ev-c", "CHANNEL_RELEASE", releasePayload, 100)

	// Unrelated event types and malformed payloads must be skipped.
	m40InsertEvent(t, repo, "g1", "ev-unrelated", "CONTRACT_UPDATE", []byte{0x08, 0x01}, 100)
	m40InsertEvent(t, repo, "g1", "ev-bad", "MANIFEST_PUBLISH", []byte{0xff, 0xff}, 100)

	refA := SwarmManifestRef{GroupID: "g1", InfoHashV2Hex: m40Hex(hashA)}
	refB := SwarmManifestRef{GroupID: "g2", InfoHashV2Hex: m40Hex(hashB)}
	refC := SwarmManifestRef{GroupID: "g1", InfoHashV2Hex: m40Hex(hashC)}
	refMissing := SwarmManifestRef{GroupID: "g1", InfoHashV2Hex: m40Hex(hashMissing)}

	refs := []SwarmManifestRef{
		refA,
		refB,
		refC,
		refMissing,
		{GroupID: "g1", InfoHashV2Hex: "not-hex"},
		{GroupID: "", InfoHashV2Hex: m40Hex(hashA)},
	}
	got, err := repo.GetManifestsByInfoHashBatch(ctx, refs, DefaultManifestBatchRows)
	if err != nil {
		t.Fatalf("GetManifestsByInfoHashBatch: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("resolved %d manifests, want 3: %+v", len(got), got)
	}
	if manifest := got[refA]; manifest == nil || manifest.GetTitle() != "Discovery" {
		t.Fatalf("refA = %+v, want Discovery", got[refA])
	}
	if manifest := got[refB]; manifest == nil || manifest.GetTitle() != "Kind of Blue" {
		t.Fatalf("refB = %+v, want Kind of Blue", got[refB])
	}
	if manifest := got[refC]; manifest == nil || manifest.GetTitle() != "Channel Album" {
		t.Fatalf("refC = %+v, want Channel Album", got[refC])
	}
	if _, ok := got[refMissing]; ok {
		t.Fatal("missing manifest resolved")
	}

	again, err := repo.GetManifestsByInfoHashBatch(ctx, refs, DefaultManifestBatchRows)
	if err != nil {
		t.Fatalf("second GetManifestsByInfoHashBatch: %v", err)
	}
	if !reflect.DeepEqual(got, again) {
		t.Fatal("batch lookup is not deterministic")
	}
}

func TestM40ManifestBatchLookupNewestStoredWins(t *testing.T) {
	t.Parallel()

	repo, _ := openTestRepo(t)
	m40CreateGroup(t, repo, "g1")
	hash := m40Hash(0x11)
	ref := SwarmManifestRef{GroupID: "g1", InfoHashV2Hex: m40Hex(hash)}

	// Insertion order is the contract: the later-stored manifest wins even when
	// its timestamp is older, because M40 bounds the scan by rowid instead of
	// sorting the unindexed timestamp column.
	m40InsertEvent(t, repo, "g1", "ev-old", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-old", hash, "Old", &pbv1.FileEntry{RelativePath: "old.flac"}), 999)
	m40InsertEvent(t, repo, "g1", "ev-new", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-new", hash, "New", &pbv1.FileEntry{RelativePath: "new.flac"}), 1)

	got, err := repo.GetManifestsByInfoHashBatch(context.Background(), []SwarmManifestRef{ref}, DefaultManifestBatchRows)
	if err != nil {
		t.Fatalf("GetManifestsByInfoHashBatch: %v", err)
	}
	if manifest := got[ref]; manifest == nil || manifest.GetTitle() != "New" {
		t.Fatalf("resolved %+v, want the most recently stored manifest", got[ref])
	}
}

func TestM40ManifestBatchLookupBoundedAndCanceled(t *testing.T) {
	t.Parallel()

	repo, _ := openTestRepo(t)
	m40CreateGroup(t, repo, "g1")
	hashTarget := m40Hash(0x21)
	ref := SwarmManifestRef{GroupID: "g1", InfoHashV2Hex: m40Hex(hashTarget)}

	m40InsertEvent(t, repo, "g1", "ev-target", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-target", hashTarget, "Target"), 1)
	// A newer stored manifest fills the single-row window, so the older target is
	// intentionally unresolved rather than triggering an unbounded scan.
	m40InsertEvent(t, repo, "g1", "ev-other", "MANIFEST_PUBLISH", m40ManifestPayload(t, "man-other", m40Hash(0x22), "Other"), 2)

	got, err := repo.GetManifestsByInfoHashBatch(context.Background(), []SwarmManifestRef{ref}, 1)
	if err != nil {
		t.Fatalf("bounded lookup: %v", err)
	}
	if _, ok := got[ref]; ok {
		t.Fatal("bounded lookup resolved a manifest outside the row window")
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	got, err = repo.GetManifestsByInfoHashBatch(canceled, []SwarmManifestRef{ref}, 10)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup error = %v, want context.Canceled", err)
	}
	if len(got) != 0 {
		t.Fatalf("canceled lookup returned %d manifests", len(got))
	}

	invalid := []SwarmManifestRef{{GroupID: "", InfoHashV2Hex: m40Hex(hashTarget)}, {GroupID: "g1", InfoHashV2Hex: "zz"}}
	got, err = repo.GetManifestsByInfoHashBatch(context.Background(), invalid, 10)
	if err != nil {
		t.Fatalf("invalid refs lookup: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("invalid refs resolved %d manifests", len(got))
	}
}
