package control

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestInviteTokenRoundTripAndValidation(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	inviter, err := ppcrypto.GenerateIdentity("inviter-host", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	addrs := []string{"/ip4/127.0.0.1/tcp/4001/p2p/12D3KooWExample"}

	token, expiresAt, err := CreateInviteToken(
		inviter,
		"grp-jazz",
		"Jazz Club",
		pbv1.GroupTier_GROUP_TIER_PRIVATE,
		1,
		secret,
		addrs,
		now,
		2*time.Hour,
	)
	if err != nil {
		t.Fatalf("CreateInviteToken: %v", err)
	}
	if !strings.HasPrefix(token, inviteTokenPrefix) {
		t.Fatalf("expected prefix %q, got %q", inviteTokenPrefix, token)
	}
	if expiresAt != now.Add(2*time.Hour).Unix() {
		t.Fatalf("expiresAt = %d, want %d", expiresAt, now.Add(2*time.Hour).Unix())
	}

	parsed, err := ParseAndVerifyInvite([]byte(token), now.Add(time.Hour))
	if err != nil {
		t.Fatalf("ParseAndVerifyInvite: %v", err)
	}
	if parsed.GroupId != "grp-jazz" || parsed.GroupName != "Jazz Club" || !bytes.Equal(parsed.GroupSecret, secret) {
		t.Fatalf("unexpected parsed invite: %+v", parsed)
	}
	if len(parsed.BootstrapAddrs) != 1 || parsed.BootstrapAddrs[0] != addrs[0] {
		t.Fatalf("unexpected bootstrap addrs: %v", parsed.BootstrapAddrs)
	}

	// Expired token must be rejected.
	if _, err := ParseAndVerifyInvite([]byte(token), now.Add(3*time.Hour)); err == nil {
		t.Fatal("expected expired invite to be rejected")
	}

	// Tampered invite payload must fail signature check.
	rawBytes, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, inviteTokenPrefix))
	if err != nil {
		t.Fatalf("decode raw invite: %v", err)
	}
	var tampered pbv1.GroupInvite
	if err := proto.Unmarshal(rawBytes, &tampered); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	tampered.GroupName = "Evil Group"
	tamperedBytes, err := ppcrypto.MarshalDeterministic(&tampered)
	if err != nil {
		t.Fatalf("marshal tampered: %v", err)
	}
	tamperedToken := inviteTokenPrefix + base64.RawURLEncoding.EncodeToString(tamperedBytes)
	if _, err := ParseAndVerifyInvite([]byte(tamperedToken), now); err == nil {
		t.Fatal("expected tampered invite to be rejected")
	}

	// Tier 0 (Self-Group) invites must be rejected.
	if _, _, err := CreateInviteToken(
		inviter,
		"grp-self",
		"Self",
		pbv1.GroupTier_GROUP_TIER_SELF,
		1,
		secret,
		addrs,
		now,
		0,
	); err == nil {
		t.Fatal("expected GROUP_TIER_SELF invite creation to fail")
	}
}
