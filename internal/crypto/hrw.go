package crypto

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"sort"
)

// HRWScore computes the deterministic Rendezvous Hash (Highest Random Weight) score
// for (infoHashV2, peerUserID) using HMAC-SHA256.
func HRWScore(infoHashV2 []byte, peerUserID string) [32]byte {
	mac := hmac.New(sha256.New, infoHashV2)
	_, _ = mac.Write([]byte(peerUserID))
	var out [32]byte
	mac.Sum(out[:0])
	return out
}

type scoredPeer struct {
	userID string
	score  [32]byte
}

// RankPeersHRW deterministically ranks unique, non-empty peerUserIDs in descending order
// of their HRWScore for infoHashV2. Input slice ordering does not affect the output.
func RankPeersHRW(infoHashV2 []byte, peerUserIDs []string) []string {
	if len(peerUserIDs) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(peerUserIDs))
	scored := make([]scoredPeer, 0, len(peerUserIDs))
	for _, id := range peerUserIDs {
		if id == "" {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		scored = append(scored, scoredPeer{
			userID: id,
			score:  HRWScore(infoHashV2, id),
		})
	}
	if len(scored) == 0 {
		return nil
	}

	sort.Slice(scored, func(i, j int) bool {
		if cmp := bytes.Compare(scored[i].score[:], scored[j].score[:]); cmp != 0 {
			return cmp > 0 // Highest weight first
		}
		return scored[i].userID < scored[j].userID
	})

	ranked := make([]string, len(scored))
	for i, sp := range scored {
		ranked[i] = sp.userID
	}
	return ranked
}

// TopKPeersHRW returns up to k highest-ranked unique peers for infoHashV2.
func TopKPeersHRW(infoHashV2 []byte, peerUserIDs []string, k int) []string {
	if k <= 0 {
		return nil
	}
	ranked := RankPeersHRW(infoHashV2, peerUserIDs)
	if len(ranked) <= k {
		return ranked
	}
	return ranked[:k]
}
