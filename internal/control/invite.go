package control

import (
	"crypto/ed25519"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	inviteTokenPrefix  = "ppinv1_"
	inviteTokenVersion = 1
)

// CreateInviteToken creates a signed, base64url-encoded Tier 1/N invite token containing
// the GroupSecret and bootstrap peer multiaddrs. Tier 0 (Self-Group) invites are forbidden.
func CreateInviteToken(
	inviter *ppcrypto.Identity,
	groupID string,
	groupName string,
	tier pbv1.GroupTier,
	keyEpoch uint64,
	groupSecret []byte,
	bootstrapAddrs []string,
	now time.Time,
	ttl time.Duration,
) (string, int64, error) {
	if inviter == nil {
		return "", 0, errors.New("create invite: nil inviter identity")
	}
	if groupID == "" || groupName == "" {
		return "", 0, errors.New("create invite: group_id and group_name must not be empty")
	}
	if tier != pbv1.GroupTier_GROUP_TIER_PRIVATE && tier != pbv1.GroupTier_GROUP_TIER_DYADIC {
		return "", 0, fmt.Errorf("create invite: unsupported tier %s (only DYADIC and PRIVATE groups are invitable)", tier.String())
	}
	if keyEpoch == 0 {
		return "", 0, errors.New("create invite: key_epoch must be >= 1")
	}
	if len(groupSecret) != ppcrypto.GroupSecretSize {
		return "", 0, fmt.Errorf("create invite: invalid group_secret length %d", len(groupSecret))
	}

	issuedAt := now.UTC().Unix()
	var expiresAt int64
	if ttl > 0 {
		expiresAt = now.UTC().Add(ttl).Unix()
	}

	inv := &pbv1.GroupInvite{
		Version:           inviteTokenVersion,
		GroupId:           groupID,
		GroupName:         groupName,
		Tier:              tier,
		KeyEpoch:          keyEpoch,
		GroupSecret:       append([]byte(nil), groupSecret...),
		BootstrapAddrs:    append([]string(nil), bootstrapAddrs...),
		InviterUserPubKey: inviter.UserPublicKey(),
		IssuedAt:          issuedAt,
		ExpiresAt:         expiresAt,
	}

	canonical, err := canonicalInviteBytes(inv)
	if err != nil {
		return "", 0, fmt.Errorf("create invite: %w", err)
	}
	sig, err := inviter.SignAsUser(canonical)
	if err != nil {
		return "", 0, fmt.Errorf("create invite: sign: %w", err)
	}
	inv.InviterSignature = sig

	wire, err := ppcrypto.MarshalDeterministic(inv)
	if err != nil {
		return "", 0, fmt.Errorf("create invite: marshal: %w", err)
	}
	encoded := inviteTokenPrefix + base64.RawURLEncoding.EncodeToString(wire)
	return encoded, expiresAt, nil
}

// ParseAndVerifyInvite decodes and cryptographically verifies a Tier 1/N invite token.
// It accepts either the prefixed base64url string bytes or raw deterministic Protobuf bytes.
func ParseAndVerifyInvite(rawToken []byte, now time.Time) (*pbv1.GroupInvite, error) {
	trimmed := strings.TrimSpace(string(rawToken))
	if trimmed == "" {
		return nil, errors.New("parse invite: empty token")
	}

	var protoBytes []byte
	if strings.HasPrefix(trimmed, inviteTokenPrefix) {
		var err error
		protoBytes, err = base64.RawURLEncoding.DecodeString(strings.TrimPrefix(trimmed, inviteTokenPrefix))
		if err != nil {
			return nil, fmt.Errorf("parse invite: base64 decode: %w", err)
		}
	} else {
		protoBytes = rawToken
	}

	var inv pbv1.GroupInvite
	if err := proto.Unmarshal(protoBytes, &inv); err != nil {
		return nil, fmt.Errorf("parse invite: unmarshal: %w", err)
	}

	if inv.Version != inviteTokenVersion {
		return nil, fmt.Errorf("parse invite: unsupported version %d", inv.Version)
	}
	if inv.GroupId == "" || inv.GroupName == "" {
		return nil, errors.New("parse invite: missing group_id or group_name")
	}
	if inv.Tier != pbv1.GroupTier_GROUP_TIER_PRIVATE && inv.Tier != pbv1.GroupTier_GROUP_TIER_DYADIC {
		return nil, fmt.Errorf("parse invite: invalid tier %s", inv.Tier.String())
	}
	if inv.KeyEpoch == 0 {
		return nil, errors.New("parse invite: key_epoch must be >= 1")
	}
	if len(inv.GroupSecret) != ppcrypto.GroupSecretSize {
		return nil, fmt.Errorf("parse invite: invalid group_secret length %d", len(inv.GroupSecret))
	}
	if len(inv.InviterUserPubKey) != ed25519.PublicKeySize {
		return nil, errors.New("parse invite: invalid inviter_user_pub_key length")
	}
	if len(inv.InviterSignature) != ed25519.SignatureSize {
		return nil, errors.New("parse invite: invalid inviter_signature length")
	}
	if inv.IssuedAt <= 0 {
		return nil, errors.New("parse invite: non-positive issued_at")
	}
	if inv.ExpiresAt != 0 {
		if inv.ExpiresAt < inv.IssuedAt {
			return nil, errors.New("parse invite: expires_at precedes issued_at")
		}
		if now.UTC().Unix() > inv.ExpiresAt {
			return nil, errors.New("parse invite: token expired")
		}
	}

	canonical, err := canonicalInviteBytes(&inv)
	if err != nil {
		return nil, fmt.Errorf("parse invite: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(inv.InviterUserPubKey), canonical, inv.InviterSignature) {
		return nil, errors.New("parse invite: invalid inviter signature")
	}

	return &inv, nil
}

func canonicalInviteBytes(inv *pbv1.GroupInvite) ([]byte, error) {
	cloned, ok := proto.Clone(inv).(*pbv1.GroupInvite)
	if !ok {
		return nil, errors.New("canonical invite: unexpected clone type")
	}
	cloned.InviterSignature = nil
	return ppcrypto.MarshalDeterministic(cloned)
}
