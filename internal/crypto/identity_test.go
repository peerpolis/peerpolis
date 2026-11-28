package crypto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"path/filepath"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestIdentityGenerationAndUserID(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	id, err := GenerateIdentity("workstation", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	if len(id.UserPublicKey()) != ed25519.PublicKeySize {
		t.Fatalf("unexpected user pubkey length: %d", len(id.UserPublicKey()))
	}
	if len(id.NodePublicKey()) != ed25519.PublicKeySize {
		t.Fatalf("unexpected node pubkey length: %d", len(id.NodePublicKey()))
	}

	// Multihash SHA-256 is 2 prefix bytes (0x12 0x20) + 32 digest bytes = 34 bytes (68 hex chars).
	rawMH, err := hex.DecodeString(id.UserID())
	if err != nil {
		t.Fatalf("decode UserID hex: %v", err)
	}
	if len(rawMH) != 34 || rawMH[0] != 0x12 || rawMH[1] != 0x20 {
		t.Fatalf("unexpected UserID multihash format: %x", rawMH)
	}

	derivedAgain, err := DeriveUserID(id.UserPublicKey())
	if err != nil {
		t.Fatalf("DeriveUserID: %v", err)
	}
	if derivedAgain != id.UserID() {
		t.Fatalf("non-deterministic UserID: got %q, want %q", derivedAgain, id.UserID())
	}

	payload := []byte("peerpolis-control-plane-payload")
	sig, err := id.SignAsUser(payload)
	if err != nil {
		t.Fatalf("SignAsUser: %v", err)
	}
	if !id.VerifyUserSignature(id.UserPublicKey(), payload, sig) {
		t.Fatal("VerifyUserSignature failed for valid signature")
	}
	if id.VerifyUserSignature(id.UserPublicKey(), []byte("tampered"), sig) {
		t.Fatal("VerifyUserSignature accepted tampered payload")
	}
}

func TestDeviceCertificateValidation(t *testing.T) {
	t.Parallel()

	baseNow := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	id, err := GenerateIdentity("laptop", baseNow, 24*time.Hour)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	noExpiryID, err := GenerateIdentity("nas", baseNow, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity (no expiry): %v", err)
	}

	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	tests := []struct {
		name    string
		build   func() *pbv1.DeviceCertificate
		now     time.Time
		wantErr bool
	}{
		{
			name:    "valid certificate within TTL",
			build:   func() *pbv1.DeviceCertificate { return id.DeviceCertificate() },
			now:     baseNow.Add(12 * time.Hour),
			wantErr: false,
		},
		{
			name:    "valid certificate with no expiration",
			build:   func() *pbv1.DeviceCertificate { return noExpiryID.DeviceCertificate() },
			now:     baseNow.Add(10 * 365 * 24 * time.Hour),
			wantErr: false,
		},
		{
			name:    "expired certificate rejected",
			build:   func() *pbv1.DeviceCertificate { return id.DeviceCertificate() },
			now:     baseNow.Add(25 * time.Hour),
			wantErr: true,
		},
		{
			name: "tampered device_name rejected",
			build: func() *pbv1.DeviceCertificate {
				c := id.DeviceCertificate()
				c.DeviceName = "evil-device"
				return c
			},
			now:     baseNow,
			wantErr: true,
		},
		{
			name: "tampered node_pub_key rejected",
			build: func() *pbv1.DeviceCertificate {
				c := id.DeviceCertificate()
				c.NodePubKey = append([]byte(nil), otherPub...)
				return c
			},
			now:     baseNow,
			wantErr: true,
		},
		{
			name: "wrong user_pub_key rejected",
			build: func() *pbv1.DeviceCertificate {
				c := id.DeviceCertificate()
				c.UserPubKey = append([]byte(nil), otherPub...)
				return c
			},
			now:     baseNow,
			wantErr: true,
		},
		{
			name: "corrupted user_signature rejected",
			build: func() *pbv1.DeviceCertificate {
				c := id.DeviceCertificate()
				c.UserSignature[0] ^= 0xFF
				return c
			},
			now:     baseNow,
			wantErr: true,
		},
		{
			name:    "nil certificate rejected",
			build:   func() *pbv1.DeviceCertificate { return nil },
			now:     baseNow,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := VerifyDeviceCertificate(tc.build(), tc.now)
			if (err != nil) != tc.wantErr {
				t.Fatalf("VerifyDeviceCertificate() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestEncryptedUserKeyRoundTrip(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	id, err := GenerateIdentity("desktop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}

	passphrase := []byte("correct-horse-battery-staple")
	dir := t.TempDir()
	userKeyPath := filepath.Join(dir, "user.key.enc")
	nodeKeyPath := filepath.Join(dir, "node.key")
	certPath := filepath.Join(dir, "device.cert.pb")

	if err := SaveIdentityFiles(userKeyPath, nodeKeyPath, certPath, id, passphrase); err != nil {
		t.Fatalf("SaveIdentityFiles: %v", err)
	}

	loaded, err := LoadIdentityFiles(userKeyPath, nodeKeyPath, certPath, passphrase, now)
	if err != nil {
		t.Fatalf("LoadIdentityFiles: %v", err)
	}
	if loaded.UserID() != id.UserID() {
		t.Fatalf("loaded UserID = %q, want %q", loaded.UserID(), id.UserID())
	}
	if loaded.NodePeerID() != id.NodePeerID() {
		t.Fatalf("loaded NodePeerID = %q, want %q", loaded.NodePeerID(), id.NodePeerID())
	}

	// Wrong passphrase must fail decryption.
	if _, err := LoadIdentityFiles(userKeyPath, nodeKeyPath, certPath, []byte("wrong-pass"), now); err == nil {
		t.Fatal("LoadIdentityFiles succeeded with wrong passphrase")
	}

	// Tampered encrypted blob must fail authentication.
	blob, err := EncryptUserKey(id.userPriv, passphrase)
	if err != nil {
		t.Fatalf("EncryptUserKey: %v", err)
	}
	tampered := append([]byte(nil), blob...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := DecryptUserKey(tampered, passphrase); err == nil {
		t.Fatal("DecryptUserKey accepted tampered ciphertext")
	}
}

func TestDeterministicProtobufSigning(t *testing.T) {
	t.Parallel()

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	piecesRoot := bytes.Repeat([]byte{0xAB}, 32)
	infoHash := bytes.Repeat([]byte{0xCD}, 32)

	makeManifest := func() *pbv1.ContentManifest {
		return &pbv1.ContentManifest{
			InfoHashV2:           infoHash,
			PieceLength:          32768,
			Title:                "Kind of Blue",
			IsDirectory:          true,
			RequestProactiveSeed: true,
			TotalSizeBytes:       42000000,
			CreatedAt:            1764300000,
			Files: []*pbv1.FileEntry{
				{
					RelativePath: "01-so-what.flac",
					SizeBytes:    21000000,
					PiecesRoot:   piecesRoot,
					MimeType:     "audio/flac",
					Tags: map[string]string{
						"artist": "Miles Davis",
						"album":  "Kind of Blue",
						"title":  "So What",
						"genre":  "Jazz",
						"year":   "1959",
					},
				},
			},
		}
	}

	first := makeManifest()
	if err := SignContentManifest(priv, first); err != nil {
		t.Fatalf("SignContentManifest (1): %v", err)
	}
	if err := VerifyContentManifest(first); err != nil {
		t.Fatalf("VerifyContentManifest (1): %v", err)
	}

	// Repeat signing many times to confirm map serialization determinism.
	for i := 0; i < 20; i++ {
		next := makeManifest()
		if err := SignContentManifest(priv, next); err != nil {
			t.Fatalf("SignContentManifest (%d): %v", i, err)
		}
		if next.ManifestId != first.ManifestId {
			t.Fatalf("non-deterministic ManifestId on iteration %d", i)
		}
		if !bytes.Equal(next.OwnerSignature, first.OwnerSignature) {
			t.Fatalf("non-deterministic OwnerSignature on iteration %d", i)
		}
	}

	// Tampering with manifest fields must fail verification.
	tamperedManifest := proto.Clone(first).(*pbv1.ContentManifest)
	tamperedManifest.Title = "Tampered Title"
	if err := VerifyContentManifest(tamperedManifest); err == nil {
		t.Fatal("VerifyContentManifest accepted tampered manifest")
	}

	// Also verify GroupEvent signing & tampering rejection.
	ev := &pbv1.GroupEvent{
		GroupId:        "jazz_collectors",
		KeyEpoch:       1,
		ParentEventIds: []string{"genesis"},
		Timestamp:      1764300000,
		EventType:      "MANIFEST_PUBLISH",
		Payload:        []byte("serialized-manifest"),
	}
	if err := SignGroupEvent(priv, ev); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	if err := VerifyGroupEvent(ev); err != nil {
		t.Fatalf("VerifyGroupEvent: %v", err)
	}
	evTampered := proto.Clone(ev).(*pbv1.GroupEvent)
	evTampered.Payload = []byte("mutated-payload")
	if err := VerifyGroupEvent(evTampered); err == nil {
		t.Fatal("VerifyGroupEvent accepted tampered payload")
	}

	// Verify GroupContract signing & tampering rejection.
	contract := &pbv1.GroupContract{
		ContractId:          "contract-1",
		GroupId:             "jazz_collectors",
		Version:             1,
		EffectiveAt:         1764300000,
		AllowProactivePush:  true,
		ProactiveSeedTarget: 5,
	}
	if err := SignGroupContract(priv, contract); err != nil {
		t.Fatalf("SignGroupContract: %v", err)
	}
	if err := VerifyGroupContract(priv.Public().(ed25519.PublicKey), contract); err != nil {
		t.Fatalf("VerifyGroupContract: %v", err)
	}
	contract.ProactiveSeedTarget = 99
	if err := VerifyGroupContract(priv.Public().(ed25519.PublicKey), contract); err == nil {
		t.Fatal("VerifyGroupContract accepted tampered contract")
	}
}

func TestTier0DeviceDerivationAndSelfGroupDeterminism(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	devA, err := GenerateIdentity("laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	devB, err := devA.DeriveDeviceIdentity("nas", now, 0)
	if err != nil {
		t.Fatalf("DeriveDeviceIdentity: %v", err)
	}
	other, err := GenerateIdentity("stranger", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity other: %v", err)
	}

	if devA.UserID() != devB.UserID() {
		t.Fatalf("expected matching UserID: A=%q B=%q", devA.UserID(), devB.UserID())
	}
	if devA.NodePeerID() == devB.NodePeerID() {
		t.Fatal("expected distinct NodePeerIDs for separate devices")
	}
	if err := VerifyDeviceCertificate(devB.DeviceCertificate(), now); err != nil {
		t.Fatalf("VerifyDeviceCertificate devB: %v", err)
	}

	gidA, err := devA.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID A: %v", err)
	}
	gidB, err := devB.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID B: %v", err)
	}
	gidOther, err := other.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID other: %v", err)
	}
	if gidA != gidB || gidA == gidOther {
		t.Fatalf("unexpected SelfGroupIDs: A=%q B=%q other=%q", gidA, gidB, gidOther)
	}

	secA, err := devA.DeriveSelfGroupSecret()
	if err != nil {
		t.Fatalf("DeriveSelfGroupSecret A: %v", err)
	}
	secB, err := devB.DeriveSelfGroupSecret()
	if err != nil {
		t.Fatalf("DeriveSelfGroupSecret B: %v", err)
	}
	secOther, err := other.DeriveSelfGroupSecret()
	if err != nil {
		t.Fatalf("DeriveSelfGroupSecret other: %v", err)
	}
	if len(secA) != GroupSecretSize || !bytes.Equal(secA, secB) || bytes.Equal(secA, secOther) {
		t.Fatal("SelfGroupSecret derivation mismatch")
	}
}
