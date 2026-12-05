package control

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// SourceDiscoveryTopic derives the group-scoped signed-discovery GossipSub topic
// from the group's active GroupSecret. Only members that hold the secret can
// derive the topic, so it doubles as membership proof and keeps advertisements
// invisible outside the group. A missing runtime or a group without a secret
// (public tier) yields false.
func (gm *GroupManager) SourceDiscoveryTopic(ctx context.Context, groupID string) (string, bool) {
	if gm == nil || gm.repo == nil || ctx.Err() != nil {
		return "", false
	}
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return "", false
	}
	gm.mu.RLock()
	_, joined := gm.runtimes[groupID]
	gm.mu.RUnlock()
	if !joined {
		return "", false
	}
	rec, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil || rec == nil || len(rec.GroupSecret) == 0 {
		return "", false
	}
	mac := hmac.New(sha256.New, rec.GroupSecret)
	_, _ = mac.Write([]byte("peerpolis/source-ad/v1|" + groupID))
	sum := mac.Sum(nil)
	return "/peerpolis/source-ad/1.0.0/group/" + hex.EncodeToString(sum[:16]), true
}
