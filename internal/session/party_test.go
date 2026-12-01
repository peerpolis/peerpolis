package session

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

type mockGroupDirectory struct {
	mu             sync.RWMutex
	groups         map[string]*storage.GroupRecord
	members        map[string]map[string]bool // groupID -> userID -> bool
	revokedIDs     map[string]bool
	revokedPubKeys [][]byte
}

func newMockGroupDirectory() *mockGroupDirectory {
	return &mockGroupDirectory{
		groups:     make(map[string]*storage.GroupRecord),
		members:    make(map[string]map[string]bool),
		revokedIDs: make(map[string]bool),
	}
}

func (d *mockGroupDirectory) PutGroup(g *storage.GroupRecord, memberUserIDs ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	cp := *g
	cp.GroupSecret = append([]byte(nil), g.GroupSecret...)
	d.groups[g.GroupID] = &cp
	if d.members[g.GroupID] == nil {
		d.members[g.GroupID] = make(map[string]bool)
	}
	for _, uid := range memberUserIDs {
		d.members[g.GroupID][uid] = true
	}
}

func (d *mockGroupDirectory) RevokeDevice(deviceID string, pubKey []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if deviceID != "" {
		d.revokedIDs[deviceID] = true
	}
	if len(pubKey) == ed25519.PublicKeySize {
		d.revokedPubKeys = append(d.revokedPubKeys, append([]byte(nil), pubKey...))
	}
}

func (d *mockGroupDirectory) GetGroup(_ context.Context, groupID string) (*storage.GroupRecord, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	g, ok := d.groups[groupID]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := *g
	cp.GroupSecret = append([]byte(nil), g.GroupSecret...)
	return &cp, nil
}

func (d *mockGroupDirectory) IsGroupMember(_ context.Context, groupID, userID string) (bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.members[groupID][userID], nil
}

func (d *mockGroupDirectory) IsDeviceRevoked(_ context.Context, deviceID string, nodePubKey, devicePubKey []byte) (bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.revokedIDs[deviceID] {
		return true, nil
	}
	for _, pk := range d.revokedPubKeys {
		if bytes.Equal(pk, nodePubKey) || bytes.Equal(pk, devicePubKey) {
			return true, nil
		}
	}
	return false, nil
}

func peerIDForIdentity(t *testing.T, id *ppcrypto.Identity) peer.ID {
	t.Helper()
	pub, err := libp2pcrypto.UnmarshalEd25519PublicKey(id.NodePublicKey())
	if err != nil {
		t.Fatalf("UnmarshalEd25519PublicKey: %v", err)
	}
	pid, err := peer.IDFromPublicKey(pub)
	if err != nil {
		t.Fatalf("peer.IDFromPublicKey: %v", err)
	}
	return pid
}

func TestManager_SecurityRejections(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	idHost, err := ppcrypto.GenerateIdentity("host-dev", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity host: %v", err)
	}
	idMember, err := ppcrypto.GenerateIdentity("member-dev", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity member: %v", err)
	}
	idOutsider, err := ppcrypto.GenerateIdentity("outsider-dev", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity outsider: %v", err)
	}

	pidHost := peerIDForIdentity(t, idHost)
	pidMember := peerIDForIdentity(t, idMember)
	pidOutsider := peerIDForIdentity(t, idOutsider)

	secretEpoch1, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret e1: %v", err)
	}
	secretEpoch2, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret e2: %v", err)
	}

	const groupID = "grp-private-party"
	dirHost := newMockGroupDirectory()
	dirHost.PutGroup(&storage.GroupRecord{
		GroupID:     groupID,
		Name:        "Private Party",
		Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:    2,
		GroupSecret: secretEpoch2,
	}, idHost.UserID(), idMember.UserID())

	// Member directory matches epoch 2; outsider also knows secretEpoch2 (worst-case key leak)
	// to prove membership ACL still rejects outsiders.
	dirMember := newMockGroupDirectory()
	dirMember.PutGroup(&storage.GroupRecord{
		GroupID:     groupID,
		Name:        "Private Party",
		Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:    2,
		GroupSecret: secretEpoch2,
	}, idHost.UserID(), idMember.UserID())

	dirOldEpoch := newMockGroupDirectory()
	dirOldEpoch.PutGroup(&storage.GroupRecord{
		GroupID:     groupID,
		Name:        "Private Party",
		Tier:        pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch:    1,
		GroupSecret: secretEpoch1,
	}, idHost.UserID(), idMember.UserID())

	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clockFn := func() time.Time { return now }

	mgrHost, err := NewManager(nil, pidHost, idHost, dirHost, ManagerConfig{Clock: clockFn, Logger: discardLogger})
	if err != nil {
		t.Fatalf("NewManager host: %v", err)
	}
	defer func() { _ = mgrHost.Close() }()
	if _, err := mgrHost.JoinGroupSession(ctx, groupID, "Host"); err != nil {
		t.Fatalf("JoinGroupSession host: %v", err)
	}

	mgrMember, err := NewManager(nil, pidMember, idMember, dirMember, ManagerConfig{Clock: clockFn, Logger: discardLogger})
	if err != nil {
		t.Fatalf("NewManager member: %v", err)
	}
	defer func() { _ = mgrMember.Close() }()

	mgrOutsider, err := NewManager(nil, pidOutsider, idOutsider, dirMember, ManagerConfig{Clock: clockFn, Logger: discardLogger})
	if err != nil {
		t.Fatalf("NewManager outsider: %v", err)
	}
	defer func() { _ = mgrOutsider.Close() }()

	mgrOldEpoch, err := NewManager(nil, pidMember, idMember, dirOldEpoch, ManagerConfig{Clock: clockFn, Logger: discardLogger})
	if err != nil {
		t.Fatalf("NewManager old epoch: %v", err)
	}
	defer func() { _ = mgrOldEpoch.Close() }()

	validEnv := &pbv1.SessionEnvelope{
		GroupId:      groupID,
		SessionId:    DeterministicSessionID(groupID),
		Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT,
		SenderPeerId: pidMember.String(),
		SentAtMs:     now.UnixMilli(),
		Participant:  makeParticipant(pidMember.String(), idMember.UserID(), "Member", now.UnixMilli()),
	}

	// 1. Valid member frame succeeds.
	validWire, err := mgrMember.EncodeWireFrame(ctx, validEnv)
	if err != nil {
		t.Fatalf("EncodeWireFrame valid: %v", err)
	}
	if err := mgrHost.IngestWireFrame(ctx, groupID, validWire, pidMember); err != nil {
		t.Fatalf("expected valid member frame to succeed, got %v", err)
	}

	// 2. Tampered AEAD ciphertext is rejected.
	var enc pbv1.EncryptedGroupEnvelope
	if err := proto.Unmarshal(validWire, &enc); err != nil {
		t.Fatalf("unmarshal enc: %v", err)
	}
	enc.Ciphertext[0] ^= 0xFF
	tamperedCipher, _ := ppcrypto.MarshalDeterministic(&enc)
	if err := mgrHost.IngestWireFrame(ctx, groupID, tamperedCipher, pidMember); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for tampered ciphertext, got %v", err)
	}

	// 3. Cross-domain replay sealed with SealGroupEnvelope (wrong AAD) is rejected.
	signedEnv := proto.Clone(validEnv).(*pbv1.SessionEnvelope)
	signedEnv.KeyEpoch = 2
	if err := idMember.SignSessionEnvelope(signedEnv); err != nil {
		t.Fatalf("SignSessionEnvelope: %v", err)
	}
	plainSigned, _ := ppcrypto.MarshalDeterministic(signedEnv)
	wrongDomainEnc, err := ppcrypto.SealGroupEnvelope(groupID, 2, secretEpoch2, plainSigned)
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}
	wrongDomainWire, _ := ppcrypto.MarshalDeterministic(wrongDomainEnc)
	if err := mgrHost.IngestWireFrame(ctx, groupID, wrongDomainWire, pidMember); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for cross-domain envelope AAD, got %v", err)
	}

	// 4. Tampered Ed25519 signature inside validly encrypted AEAD frame is rejected.
	badSigEnv := proto.Clone(signedEnv).(*pbv1.SessionEnvelope)
	badSigEnv.Signature[0] ^= 0x01
	badSigPlain, _ := ppcrypto.MarshalDeterministic(badSigEnv)
	badSigEnc, _ := ppcrypto.SealSessionEnvelope(groupID, 2, secretEpoch2, badSigPlain)
	badSigWire, _ := ppcrypto.MarshalDeterministic(badSigEnc)
	if err := mgrHost.IngestWireFrame(ctx, groupID, badSigWire, pidMember); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for tampered Ed25519 signature, got %v", err)
	}

	// 5. Wrong-epoch ciphertext (epoch 1 when group is at epoch 2) is rejected.
	oldEpochWire, err := mgrOldEpoch.EncodeWireFrame(ctx, validEnv)
	if err != nil {
		t.Fatalf("EncodeWireFrame old epoch: %v", err)
	}
	if err := mgrHost.IngestWireFrame(ctx, groupID, oldEpochWire, pidMember); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for wrong-epoch ciphertext, got %v", err)
	}

	// 6. Non-member user (even if holding current GroupSecret) is rejected.
	outsiderWire, err := mgrOutsider.EncodeWireFrame(ctx, &pbv1.SessionEnvelope{
		GroupId:      groupID,
		SessionId:    DeterministicSessionID(groupID),
		Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT,
		SenderPeerId: pidOutsider.String(),
		SentAtMs:     now.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("EncodeWireFrame outsider: %v", err)
	}
	if err := mgrHost.IngestWireFrame(ctx, groupID, outsiderWire, pidOutsider); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for non-member sender, got %v", err)
	}

	// 7. Spoofed libp2p sender peer_id mismatch is rejected.
	if err := mgrHost.IngestWireFrame(ctx, groupID, validWire, pidOutsider); !errors.Is(err, ErrUnauthorizedPeer) {
		t.Fatalf("expected ErrUnauthorizedPeer for spoofed fromPeer, got %v", err)
	}

	// 8. Milestone 7 revoked device is rejected.
	dirHost.RevokeDevice(idMember.DeviceID(), idMember.NodePublicKey())
	if err := mgrHost.IngestWireFrame(ctx, groupID, validWire, pidMember); !errors.Is(err, identity.ErrDeviceRevoked) {
		t.Fatalf("expected identity.ErrDeviceRevoked for revoked device, got %v", err)
	}
}
