package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func openTestRepo(t *testing.T) (*Repository, *DB) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return NewRepository(db), db
}

func makeSignedTestEvent(t *testing.T, id *ppcrypto.Identity, groupID string, parents []string, ts int64, eventType string, payload []byte) *pbv1.GroupEvent {
	t.Helper()
	ev := &pbv1.GroupEvent{
		GroupId:        groupID,
		KeyEpoch:       1,
		ParentEventIds: parents,
		Timestamp:      ts,
		EventType:      eventType,
		Payload:        payload,
	}
	if err := id.SignGroupEvent(ev); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	return ev
}

func TestRepositoryGroupsAndMembers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo, _ := openTestRepo(t)

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	alice, err := ppcrypto.GenerateIdentity("alice-laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	if err := repo.UpsertPeer(ctx, PeerRecord{
		UserID:      alice.UserID(),
		UserPubKey:  alice.UserPublicKey(),
		DisplayName: "Alice",
		FirstSeenAt: 1000,
		LastSeenAt:  1000,
	}); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}

	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID:           "grp-private",
		Name:              "Jazz Club",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:          1,
		GroupSecret:       secret,
		LocalPoolCapBytes: 1024,
		CreatedAt:         1001,
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	if err := repo.UpsertGroupMember(ctx, GroupMemberRecord{
		GroupID:          "grp-private",
		UserID:           alice.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		ContractAccepted: true,
		JoinedAt:         1001,
	}); err != nil {
		t.Fatalf("UpsertGroupMember: %v", err)
	}

	got, err := repo.GetGroup(ctx, "grp-private")
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}
	if got.Name != "Jazz Club" || got.Tier != pbv1.GroupTier_GROUP_TIER_PRIVATE || !bytes.Equal(got.GroupSecret, secret) {
		t.Fatalf("unexpected group record: %+v", got)
	}

	members, err := repo.ListGroupMembers(ctx, "grp-private")
	if err != nil {
		t.Fatalf("ListGroupMembers: %v", err)
	}
	if len(members) != 1 || members[0].UserID != alice.UserID() || members[0].Role != pbv1.GroupRole_GROUP_ROLE_ADMIN {
		t.Fatalf("unexpected members: %+v", members)
	}
}

func TestRepositoryGroupEventHeadsAndOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	alice, err := ppcrypto.GenerateIdentity("alice-box", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}

	setupGroup := func(t *testing.T) *Repository {
		t.Helper()
		repo, _ := openTestRepo(t)
		if err := repo.CreateGroup(ctx, GroupRecord{
			GroupID:     "grp-dag",
			Name:        "DAG Test",
			Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
			KeyEpoch:    1,
			GroupSecret: secret,
			CreatedAt:   1000,
		}); err != nil {
			t.Fatalf("CreateGroup: %v", err)
		}
		return repo
	}

	// Build DAG: E1 -> {E2a, E2b} -> E3
	e1 := makeSignedTestEvent(t, alice, "grp-dag", nil, 1001, "NOTE", []byte("e1"))
	e2a := makeSignedTestEvent(t, alice, "grp-dag", []string{e1.EventId}, 1002, "NOTE", []byte("e2a"))
	e2b := makeSignedTestEvent(t, alice, "grp-dag", []string{e1.EventId}, 1003, "NOTE", []byte("e2b"))
	e3 := makeSignedTestEvent(t, alice, "grp-dag", []string{e2a.EventId, e2b.EventId}, 1004, "NOTE", []byte("e3"))

	t.Run("in-order linear fork merge and idempotency", func(t *testing.T) {
		t.Parallel()
		repo := setupGroup(t)

		inserted, err := repo.InsertGroupEvent(ctx, e1, alice.UserID())
		if err != nil || !inserted {
			t.Fatalf("insert e1: inserted=%v err=%v", inserted, err)
		}
		// Duplicate insert is a no-op.
		inserted, err = repo.InsertGroupEvent(ctx, e1, alice.UserID())
		if err != nil || inserted {
			t.Fatalf("duplicate insert e1: inserted=%v err=%v", inserted, err)
		}

		heads, err := repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e1.EventId}) {
			t.Fatalf("heads after e1 = %v, want [%s]", heads, e1.EventId)
		}

		if _, err := repo.InsertGroupEvent(ctx, e2a, alice.UserID()); err != nil {
			t.Fatalf("insert e2a: %v", err)
		}
		if _, err := repo.InsertGroupEvent(ctx, e2b, alice.UserID()); err != nil {
			t.Fatalf("insert e2b: %v", err)
		}

		heads, err = repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		wantForkHeads := []string{e2a.EventId, e2b.EventId}
		if wantForkHeads[0] > wantForkHeads[1] {
			wantForkHeads[0], wantForkHeads[1] = wantForkHeads[1], wantForkHeads[0]
		}
		if !reflect.DeepEqual(heads, wantForkHeads) {
			t.Fatalf("heads after fork = %v, want %v", heads, wantForkHeads)
		}

		if _, err := repo.InsertGroupEvent(ctx, e3, alice.UserID()); err != nil {
			t.Fatalf("insert e3: %v", err)
		}
		heads, err = repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e3.EventId}) {
			t.Fatalf("heads after merge = %v, want [%s]", heads, e3.EventId)
		}

		// Verify GetMissingEvents returns ancestors strictly before descendants.
		missing, err := repo.GetMissingEvents(ctx, "grp-dag", map[string]struct{}{e1.EventId: {}})
		if err != nil {
			t.Fatalf("GetMissingEvents: %v", err)
		}
		if len(missing) != 3 {
			t.Fatalf("missing len = %d, want 3", len(missing))
		}
		if missing[2].EventId != e3.EventId {
			t.Fatalf("expected merge event e3 last, got %s", missing[2].EventId)
		}
	})

	t.Run("out-of-order arrival converges deterministically", func(t *testing.T) {
		t.Parallel()
		repo := setupGroup(t)

		// Insert children before parents.
		for _, ev := range []*pbv1.GroupEvent{e3, e2b, e2a, e1} {
			if _, err := repo.InsertGroupEvent(ctx, ev, alice.UserID()); err != nil {
				t.Fatalf("insert %s: %v", ev.EventId, err)
			}
		}

		heads, err := repo.GetGroupHeadEventIDs(ctx, "grp-dag")
		if err != nil {
			t.Fatalf("GetGroupHeadEventIDs: %v", err)
		}
		if !reflect.DeepEqual(heads, []string{e3.EventId}) {
			t.Fatalf("out-of-order heads = %v, want [%s]", heads, e3.EventId)
		}
	})
}
