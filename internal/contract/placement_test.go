package contract

import (
	"crypto/sha256"
	"fmt"
	"reflect"
	"testing"
)

func TestSelectProactiveSeeders_DeterminismAndPublisherExclusion(t *testing.T) {
	infoHash := sha256.Sum256([]byte("album-release-v1"))
	peersA := []string{"peer-a", "peer-b", "peer-c", "peer-d", "peer-e"}
	peersShuffled := []string{"peer-e", "peer-c", "peer-a", "peer-d", "peer-b", "peer-b", ""}

	got1 := SelectProactiveSeeders(infoHash[:], "peer-a", peersA, 2)
	got2 := SelectProactiveSeeders(infoHash[:], "peer-a", peersShuffled, 2)

	if len(got1) != 2 {
		t.Fatalf("expected 2 selected seeders, got %d (%v)", len(got1), got1)
	}
	if !reflect.DeepEqual(got1, got2) {
		t.Fatalf("HRW placement not input-order invariant: %v vs %v", got1, got2)
	}
	for _, uid := range got1 {
		if uid == "peer-a" {
			t.Fatalf("publisher peer-a must never be selected for Push-to-Pool")
		}
	}

	// Verify ShouldLocalPeerProactivelySeed agrees with SelectProactiveSeeders for every peer.
	selectedSet := map[string]bool{got1[0]: true, got1[1]: true}
	for _, uid := range peersA {
		sel, rank := ShouldLocalPeerProactivelySeed(infoHash[:], uid, "peer-a", peersA, 2)
		if uid == "peer-a" {
			if sel || rank != -1 {
				t.Fatalf("publisher should have (false, -1), got (%v, %d)", sel, rank)
			}
			continue
		}
		if sel != selectedSet[uid] {
			t.Fatalf("peer %s: ShouldLocalPeerProactivelySeed=%v, expected %v (rank=%d)", uid, sel, selectedSet[uid], rank)
		}
	}
}

func TestHRWPlacement_StabilityOnMembershipChange(t *testing.T) {
	basePeers := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		basePeers = append(basePeers, fmt.Sprintf("user-%02d", i))
	}
	withExtra := append(append([]string(nil), basePeers...), "user-20")

	// Across 200 items, adding 1 peer to a 20-peer ring should disrupt ~1/21 (~5%) of top-1 placements.
	const items = 200
	changed := 0
	for i := 0; i < items; i++ {
		h := sha256.Sum256([]byte(fmt.Sprintf("item-%d", i)))
		before := SelectProactiveSeeders(h[:], "publisher", basePeers, 1)
		after := SelectProactiveSeeders(h[:], "publisher", withExtra, 1)
		if before[0] != after[0] {
			if after[0] != "user-20" {
				t.Fatalf("item %d: non-minimal HRW churn: before=%s after=%s (expected only new peer user-20 to displace)", i, before[0], after[0])
			}
			changed++
		}
	}
	if changed == 0 || changed > items/4 {
		t.Fatalf("unexpected HRW churn count %d/%d when adding 1 peer to 20", changed, items)
	}
}

func TestSelectHealingCandidates_NextInRing(t *testing.T) {
	infoHash := sha256.Sum256([]byte("heal-target"))
	peers := []string{"u1", "u2", "u3", "u4", "u5"}

	fullOrder := SelectProactiveSeeders(infoHash[:], "", peers, len(peers))
	if len(fullOrder) != 5 {
		t.Fatalf("expected full ring of 5 peers, got %v", fullOrder)
	}

	// Exclude top 2 (e.g. 1 healthy seeder + 1 audit-revoked peer): next-in-ring must be fullOrder[2], fullOrder[3].
	excluded := map[string]struct{}{
		fullOrder[0]: {},
		fullOrder[1]: {},
	}
	healers := SelectHealingCandidates(infoHash[:], peers, excluded, 2)
	want := []string{fullOrder[2], fullOrder[3]}
	if !reflect.DeepEqual(healers, want) {
		t.Fatalf("SelectHealingCandidates got %v, want %v", healers, want)
	}
}
