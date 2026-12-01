package storage

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestMilestone7DevicesRevocationsAndSocialShares(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "peerpolis.db")
	db, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()

	// Idempotent re-migration must succeed cleanly.
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("re-Migrate: %v", err)
	}

	repo := NewRepository(db)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	rootID, err := ppcrypto.GenerateIdentity("laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	phoneID, err := rootID.DeriveDeviceIdentity("phone", now.Add(time.Minute), 0)
	if err != nil {
		t.Fatalf("DeriveDeviceIdentity: %v", err)
	}

	certBytes, err := ppcrypto.MarshalDeterministic(phoneID.DeviceCertificate())
	if err != nil {
		t.Fatalf("MarshalDeterministic cert: %v", err)
	}
	phoneDevID, err := ppcrypto.DeriveNodeID(phoneID.NodePublicKey())
	if err != nil {
		t.Fatalf("DeriveNodeID: %v", err)
	}

	if err := repo.UpsertDevice(ctx, DeviceRecord{
		DeviceID:     phoneDevID,
		UserID:       rootID.UserID(),
		DeviceName:   "phone",
		NodePubKey:   phoneID.NodePublicKey(),
		DevicePubKey: phoneID.NodePublicKey(),
		Status:       DeviceStatusActive,
		IssuedAt:     now.Add(time.Minute).Unix(),
		CertBytes:    certBytes,
	}); err != nil {
		t.Fatalf("UpsertDevice: %v", err)
	}

	activeList, err := repo.ListDevices(ctx, rootID.UserID(), false)
	if err != nil || len(activeList) != 1 || activeList[0].DeviceID != phoneDevID {
		t.Fatalf("ListDevices active = %+v, err=%v", activeList, err)
	}

	revoked, err := repo.IsDeviceRevoked(ctx, phoneDevID)
	if err != nil || revoked {
		t.Fatalf("expected device not revoked initially, got %v err=%v", revoked, err)
	}

	revEvent := &pbv1.DeviceRevocationEvent{
		RevocationId:        "rev-001",
		UserPubKey:          rootID.UserPublicKey(),
		RevokedDeviceId:     phoneDevID,
		RevokedNodePubKey:   phoneID.NodePublicKey(),
		RevokedDevicePubKey: phoneID.NodePublicKey(),
		Reason:              "lost phone",
		RevokedAt:           now.Add(2 * time.Minute).Unix(),
		SignerPubKey:        rootID.UserPublicKey(),
		Signature:           bytes.Repeat([]byte{0x42}, 64),
	}
	if err := repo.MarkDeviceRevoked(ctx, revEvent); err != nil {
		t.Fatalf("MarkDeviceRevoked: %v", err)
	}

	// Revoked status must remain monotonic even if UpsertDevice is replayed with active status.
	if err := repo.UpsertDevice(ctx, DeviceRecord{
		DeviceID:     phoneDevID,
		UserID:       rootID.UserID(),
		DeviceName:   "phone-replayed",
		NodePubKey:   phoneID.NodePublicKey(),
		DevicePubKey: phoneID.NodePublicKey(),
		Status:       DeviceStatusActive,
		IssuedAt:     now.Add(time.Minute).Unix(),
		CertBytes:    certBytes,
	}); err != nil {
		t.Fatalf("UpsertDevice replay: %v", err)
	}

	gotDev, err := repo.GetDevice(ctx, phoneDevID)
	if err != nil || gotDev.Status != DeviceStatusRevoked {
		t.Fatalf("expected monotonic revoked status, got %+v err=%v", gotDev, err)
	}
	if isRev, err := repo.IsDeviceRevoked(ctx, phoneDevID); err != nil || !isRev {
		t.Fatalf("IsDeviceRevoked = %v, err=%v", isRev, err)
	}
	if isPubRev, err := repo.IsDevicePubKeyRevoked(ctx, phoneID.NodePublicKey()); err != nil || !isPubRev {
		t.Fatalf("IsDevicePubKeyRevoked = %v, err=%v", isPubRev, err)
	}

	activeAfter, err := repo.ListDevices(ctx, rootID.UserID(), false)
	if err != nil || len(activeAfter) != 0 {
		t.Fatalf("expected 0 active devices after revocation, got %d err=%v", len(activeAfter), err)
	}
	allAfter, err := repo.ListDevices(ctx, rootID.UserID(), true)
	if err != nil || len(allAfter) != 1 || allAfter[0].Status != DeviceStatusRevoked {
		t.Fatalf("ListDevices includeRevoked = %+v err=%v", allAfter, err)
	}

	// Custodian social recovery shares + Tier 1 dyadic peer check.
	custodian, err := ppcrypto.GenerateIdentity("custodian-1", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity custodian: %v", err)
	}
	if err := repo.UpsertPeer(ctx, PeerRecord{
		UserID: rootID.UserID(), UserPubKey: rootID.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix(),
	}); err != nil {
		t.Fatalf("UpsertPeer root: %v", err)
	}
	if err := repo.UpsertPeer(ctx, PeerRecord{
		UserID: custodian.UserID(), UserPubKey: custodian.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix(),
	}); err != nil {
		t.Fatalf("UpsertPeer custodian: %v", err)
	}
	isDyadic, err := repo.IsDyadicPeer(ctx, rootID.UserID(), custodian.UserID())
	if err != nil || isDyadic {
		t.Fatalf("expected non-dyadic initially, got %v err=%v", isDyadic, err)
	}
	if err := repo.CreateGroup(ctx, GroupRecord{
		GroupID: "dyadic-1", Name: "Alice-Bob", Tier: pbv1.GroupTier_GROUP_TIER_DYADIC,
		KeyEpoch: 1, GroupSecret: bytes.Repeat([]byte{0x11}, 32), CreatedAt: now.Unix(),
	}); err != nil {
		t.Fatalf("CreateGroup dyadic: %v", err)
	}
	_ = repo.UpsertGroupMember(ctx, GroupMemberRecord{GroupID: "dyadic-1", UserID: rootID.UserID(), Role: pbv1.GroupRole_GROUP_ROLE_ADMIN, ContractAccepted: true, JoinedAt: now.Unix()})
	_ = repo.UpsertGroupMember(ctx, GroupMemberRecord{GroupID: "dyadic-1", UserID: custodian.UserID(), Role: pbv1.GroupRole_GROUP_ROLE_MEMBER, ContractAccepted: true, JoinedAt: now.Unix()})

	isDyadic, err = repo.IsDyadicPeer(ctx, rootID.UserID(), custodian.UserID())
	if err != nil || !isDyadic {
		t.Fatalf("expected dyadic peer = true, got %v err=%v", isDyadic, err)
	}

	share := &pbv1.SocialRecoveryShare{
		Version:            1,
		RecoveryId:         "rec-123",
		OwnerUserId:        rootID.UserID(),
		OwnerPubKey:        rootID.UserPublicKey(),
		CustodianUserId:    custodian.UserID(),
		CustodianPubKey:    custodian.UserPublicKey(),
		ShareIndex:         1,
		Threshold:          2,
		TotalShares:        3,
		EphemeralX25519Pub: bytes.Repeat([]byte{0x22}, 32),
		Nonce:              bytes.Repeat([]byte{0x33}, 24),
		EncryptedShare:     bytes.Repeat([]byte{0x44}, 64),
		CreatedAt:          now.Unix(),
		OwnerSignature:     bytes.Repeat([]byte{0x55}, 64),
	}
	if err := repo.UpsertSocialRecoveryShare(ctx, share); err != nil {
		t.Fatalf("UpsertSocialRecoveryShare: %v", err)
	}
	loadedShare, err := repo.GetSocialRecoveryShare(ctx, rootID.UserID(), custodian.UserID(), "")
	if err != nil || loadedShare.RecoveryId != "rec-123" || loadedShare.ShareIndex != 1 {
		t.Fatalf("GetSocialRecoveryShare = %+v err=%v", loadedShare, err)
	}
}
