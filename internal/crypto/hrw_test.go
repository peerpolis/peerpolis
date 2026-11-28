package crypto

import (
	"crypto/sha256"
	"fmt"
	"reflect"
	"testing"
)

func TestHRWRankingDeterminism(t *testing.T) {
	t.Parallel()

	infoHash := sha256.Sum256([]byte("album-release-v2"))
	peersA := []string{"peer-1", "peer-2", "peer-3", "peer-4", "peer-5"}
	peersB := []string{"peer-5", "peer-3", "peer-1", "peer-4", "peer-2"}
	peersWithDupes := []string{"peer-3", "", "peer-1", "peer-3", "peer-5", "peer-2", "peer-4", ""}

	rankA := RankPeersHRW(infoHash[:], peersA)
	rankB := RankPeersHRW(infoHash[:], peersB)
	rankDupes := RankPeersHRW(infoHash[:], peersWithDupes)

	if !reflect.DeepEqual(rankA, rankB) {
		t.Fatalf("HRW ranking depends on input order: %v vs %v", rankA, rankB)
	}
	if !reflect.DeepEqual(rankA, rankDupes) {
		t.Fatalf("HRW ranking failed to deduplicate/ignore empty peers: %v vs %v", rankA, rankDupes)
	}

	top2 := TopKPeersHRW(infoHash[:], peersB, 2)
	if !reflect.DeepEqual(top2, rankA[:2]) {
		t.Fatalf("TopKPeersHRW(2) = %v, want %v", top2, rankA[:2])
	}

	topAll := TopKPeersHRW(infoHash[:], peersA, 99)
	if !reflect.DeepEqual(topAll, rankA) {
		t.Fatalf("TopKPeersHRW(99) = %v, want %v", topAll, rankA)
	}

	if got := TopKPeersHRW(infoHash[:], peersA, 0); got != nil {
		t.Fatalf("TopKPeersHRW(0) = %v, want nil", got)
	}
	if got := TopKPeersHRW(infoHash[:], nil, 3); got != nil {
		t.Fatalf("TopKPeersHRW(nil, 3) = %v, want nil", got)
	}
}

func TestHRWMinimalDisruption(t *testing.T) {
	t.Parallel()

	const numPeers = 10
	peers := make([]string, numPeers)
	for i := 0; i < numPeers; i++ {
		peers[i] = fmt.Sprintf("user-%02d", i)
	}
	removedPeer := peers[numPeers-1]
	remaining := peers[:numPeers-1]

	// 1. Removing one peer must preserve the exact relative order of all remaining peers.
	sampleHash := sha256.Sum256([]byte("stability-check"))
	fullRank := RankPeersHRW(sampleHash[:], peers)
	reducedRank := RankPeersHRW(sampleHash[:], remaining)

	filtered := make([]string, 0, len(remaining))
	for _, p := range fullRank {
		if p != removedPeer {
			filtered = append(filtered, p)
		}
	}
	if !reflect.DeepEqual(filtered, reducedRank) {
		t.Fatalf("relative order changed after peer removal:\nfiltered=%v\nreduced =%v", filtered, reducedRank)
	}

	// 2. Across 1000 distinct content hashes, removing 1 of 10 peers should only remap ~10% of primary owners.
	const trials = 1000
	changed := 0
	for i := 0; i < trials; i++ {
		h := sha256.Sum256([]byte(fmt.Sprintf("content-%d", i)))
		before := TopKPeersHRW(h[:], peers, 1)[0]
		after := TopKPeersHRW(h[:], remaining, 1)[0]
		if before != after {
			if before != removedPeer {
				t.Fatalf("trial %d: primary changed from %s to %s even though %s was not removed", i, before, after, before)
			}
			changed++
		}
	}
	// Expected ~100 out of 1000; allow generous statistical bounds (50..160).
	if changed < 50 || changed > 160 {
		t.Fatalf("unexpected HRW churn when removing 1/10 peers: %d/%d changed", changed, trials)
	}
}
