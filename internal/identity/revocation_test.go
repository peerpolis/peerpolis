package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestDeviceRevocationEventSignVerifyAndTamperRejection(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	rootID, err := ppcrypto.GenerateIdentity("desktop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity root: %v", err)
	}
	phoneID, err := rootID.DeriveDeviceIdentity("phone", now.Add(time.Minute), 0)
	if err != nil {
		t.Fatalf("DeriveDeviceIdentity phone: %v", err)
	}
	otherID, err := ppcrypto.GenerateIdentity("attacker", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity attacker: %v", err)
	}

	target := storage.DeviceRecord{
		DeviceID:     phoneID.DeviceID(),
		UserID:       rootID.UserID(),
		DeviceName:   "phone",
		NodePubKey:   phoneID.NodePublicKey(),
		DevicePubKey: phoneID.DevicePublicKey(),
		Status:       storage.DeviceStatusActive,
	}

	ev, err := BuildAndSignDeviceRevocation(rootID, target, "stolen device", now.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("BuildAndSignDeviceRevocation: %v", err)
	}
	if err := VerifyDeviceRevocationEvent(ev); err != nil {
		t.Fatalf("VerifyDeviceRevocationEvent valid: %v", err)
	}

	// Attacker cannot build a revocation for rootID's device.
	if _, err := BuildAndSignDeviceRevocation(otherID, target, "forged", now); err == nil {
		t.Fatal("expected cross-user device revocation to fail")
	}

	// Tampered reason must fail verification.
	badReason := proto.Clone(ev).(*pbv1.DeviceRevocationEvent)
	badReason.Reason = "mutated"
	if err := VerifyDeviceRevocationEvent(badReason); err == nil {
		t.Fatal("expected tampered reason to fail VerifyDeviceRevocationEvent")
	}

	// Tampered signature must fail verification.
	badSig := proto.Clone(ev).(*pbv1.DeviceRevocationEvent)
	badSig.Signature[0] ^= 0xFF
	if err := VerifyDeviceRevocationEvent(badSig); err == nil {
		t.Fatal("expected corrupted signature to fail VerifyDeviceRevocationEvent")
	}

	// Unauthorized signer (signer_pub_key != user_pub_key) must fail even if validly self-signed.
	_, roguePriv, _ := ed25519.GenerateKey(rand.Reader)
	rogueEv := proto.Clone(ev).(*pbv1.DeviceRevocationEvent)
	rogueEv.SignerPubKey = roguePriv.Public().(ed25519.PublicKey)
	rogueEv.RevocationId, _ = ComputeDeviceRevocationID(rogueEv)
	canon, _ := canonicalDeviceRevocationBytes(rogueEv)
	rogueEv.Signature = ed25519.Sign(roguePriv, canon)
	if err := VerifyDeviceRevocationEvent(rogueEv); err == nil {
		t.Fatal("expected unauthorized signer_pub_key to fail VerifyDeviceRevocationEvent")
	}
}
