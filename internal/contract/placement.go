package contract

import (
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

// SelectProactiveSeeders deterministically selects up to target eligible online group peers
// via Rendezvous Hashing (HRW — Highest Random Weight) over (infoHashV2, peerUserID),
// strictly excluding publisherUserID (who already seeds the content in-place).
func SelectProactiveSeeders(
	infoHashV2 []byte,
	publisherUserID string,
	onlinePeerUserIDs []string,
	target int,
) []string {
	if len(infoHashV2) == 0 || target <= 0 || len(onlinePeerUserIDs) == 0 {
		return nil
	}

	eligible := make([]string, 0, len(onlinePeerUserIDs))
	for _, uid := range onlinePeerUserIDs {
		if uid == "" || uid == publisherUserID {
			continue
		}
		eligible = append(eligible, uid)
	}
	if len(eligible) == 0 {
		return nil
	}
	return ppcrypto.TopKPeersHRW(infoHashV2, eligible, target)
}

// ShouldLocalPeerProactivelySeed determines whether localUserID falls within the top target
// HRW-ranked eligible online peers for infoHashV2 (excluding publisherUserID).
// Returns (selected, zeroBasedRank), or (false, -1) if ineligible.
func ShouldLocalPeerProactivelySeed(
	infoHashV2 []byte,
	localUserID string,
	publisherUserID string,
	onlinePeerUserIDs []string,
	target int,
) (bool, int) {
	if len(infoHashV2) == 0 || localUserID == "" || localUserID == publisherUserID || target <= 0 {
		return false, -1
	}

	candidates := make([]string, 0, len(onlinePeerUserIDs)+1)
	candidates = append(candidates, localUserID)
	for _, uid := range onlinePeerUserIDs {
		if uid == "" || uid == publisherUserID {
			continue
		}
		candidates = append(candidates, uid)
	}

	ranked := ppcrypto.RankPeersHRW(infoHashV2, candidates)
	for i, uid := range ranked {
		if uid == localUserID {
			return i < target, i
		}
	}
	return false, -1
}

// SelectHealingCandidates deterministically picks the next needed highest-ranked online peers
// in the HRW ring for infoHashV2, excluding already-healthy seeders, audit-revoked peers, and
// any other userIDs listed in excludedUserIDs.
func SelectHealingCandidates(
	infoHashV2 []byte,
	onlinePeerUserIDs []string,
	excludedUserIDs map[string]struct{},
	needed int,
) []string {
	if len(infoHashV2) == 0 || needed <= 0 || len(onlinePeerUserIDs) == 0 {
		return nil
	}

	eligible := make([]string, 0, len(onlinePeerUserIDs))
	for _, uid := range onlinePeerUserIDs {
		if uid == "" {
			continue
		}
		if _, excluded := excludedUserIDs[uid]; excluded {
			continue
		}
		eligible = append(eligible, uid)
	}
	if len(eligible) == 0 {
		return nil
	}
	return ppcrypto.TopKPeersHRW(infoHashV2, eligible, needed)
}
