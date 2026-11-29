package crypto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

func TestGroupEnvelopeSealOpen(t *testing.T) {
	t.Parallel()

	secret, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}
	wrongSecret, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret (wrong): %v", err)
	}

	ev := &pbv1.GroupEvent{
		EventId:   "evt-123",
		GroupId:   "group-alpha",
		KeyEpoch:  3,
		EventType: "MANIFEST_PUBLISH",
		Payload:   []byte("collective-audio-manifest"),
	}
	plaintext, err := MarshalDeterministic(ev)
	if err != nil {
		t.Fatalf("MarshalDeterministic: %v", err)
	}

	env1, err := SealGroupEnvelope("group-alpha", 3, secret, plaintext)
	if err != nil {
		t.Fatalf("SealGroupEnvelope (1): %v", err)
	}
	env2, err := SealGroupEnvelope("group-alpha", 3, secret, plaintext)
	if err != nil {
		t.Fatalf("SealGroupEnvelope (2): %v", err)
	}
	if len(env1.Nonce) != XChaChaNonceSize {
		t.Fatalf("nonce length = %d, want %d", len(env1.Nonce), XChaChaNonceSize)
	}
	if bytes.Equal(env1.Nonce, env2.Nonce) {
		t.Fatal("SealGroupEnvelope reused nonce across calls")
	}

	opened, err := OpenGroupEnvelope(env1, secret)
	if err != nil {
		t.Fatalf("OpenGroupEnvelope: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Fatal("decrypted plaintext does not match original")
	}

	tests := []struct {
		name   string
		mutate func(*pbv1.EncryptedGroupEnvelope)
		secret []byte
	}{
		{
			name:   "wrong group secret rejected",
			mutate: func(e *pbv1.EncryptedGroupEnvelope) {},
			secret: wrongSecret,
		},
		{
			name: "tampered ciphertext rejected",
			mutate: func(e *pbv1.EncryptedGroupEnvelope) {
				e.Ciphertext[0] ^= 0x80
			},
			secret: secret,
		},
		{
			name: "tampered nonce rejected",
			mutate: func(e *pbv1.EncryptedGroupEnvelope) {
				e.Nonce[len(e.Nonce)-1] ^= 0x01
			},
			secret: secret,
		},
		{
			name: "mismatched group_id AAD rejected",
			mutate: func(e *pbv1.EncryptedGroupEnvelope) {
				e.GroupId = "group-beta"
			},
			secret: secret,
		},
		{
			name: "mismatched key_epoch AAD rejected",
			mutate: func(e *pbv1.EncryptedGroupEnvelope) {
				e.KeyEpoch = 4
			},
			secret: secret,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cloned := proto.Clone(env1).(*pbv1.EncryptedGroupEnvelope)
			tc.mutate(cloned)
			if _, err := OpenGroupEnvelope(cloned, tc.secret); err == nil {
				t.Fatalf("expected OpenGroupEnvelope error for %s", tc.name)
			}
		})
	}
}

func TestX25519KeyRotationEnvelope(t *testing.T) {
	t.Parallel()

	recipientPriv, err := GenerateX25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateX25519KeyPair (recipient): %v", err)
	}
	revokedPriv, err := GenerateX25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateX25519KeyPair (revoked): %v", err)
	}

	newSecret, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}

	env, err := SealKeyRotationEnvelope("group-alpha", 2, recipientPriv.PublicKey(), newSecret)
	if err != nil {
		t.Fatalf("SealKeyRotationEnvelope: %v", err)
	}

	unwrapped, err := OpenKeyRotationEnvelope(recipientPriv, env)
	if err != nil {
		t.Fatalf("OpenKeyRotationEnvelope (intended recipient): %v", err)
	}
	if !bytes.Equal(unwrapped, newSecret) {
		t.Fatal("unwrapped GroupSecret does not match original")
	}

	// Revoked/unintended peer must not be able to decrypt the rotated secret.
	if _, err := OpenKeyRotationEnvelope(revokedPriv, env); err == nil {
		t.Fatal("OpenKeyRotationEnvelope succeeded for unauthorized peer")
	}

	// Mutating epoch AAD must fail authentication.
	tampered := *env
	tampered.KeyEpoch = 99
	if _, err := OpenKeyRotationEnvelope(recipientPriv, &tampered); err == nil {
		t.Fatal("OpenKeyRotationEnvelope accepted tampered key epoch")
	}
}

func TestEd25519ToX25519KeyRotationRoundTrip(t *testing.T) {
	t.Parallel()

	for i := 0; i < 8; i++ {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("ed25519.GenerateKey: %v", err)
		}
		otherPub, otherPriv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatalf("ed25519.GenerateKey (other): %v", err)
		}
		_ = otherPub

		xPub, err := Ed25519PublicToX25519(pub)
		if err != nil {
			t.Fatalf("Ed25519PublicToX25519: %v", err)
		}
		xPriv, err := Ed25519PrivateToX25519(priv)
		if err != nil {
			t.Fatalf("Ed25519PrivateToX25519: %v", err)
		}
		otherXPriv, err := Ed25519PrivateToX25519(otherPriv)
		if err != nil {
			t.Fatalf("Ed25519PrivateToX25519 (other): %v", err)
		}

		if !bytes.Equal(xPub.Bytes(), xPriv.PublicKey().Bytes()) {
			t.Fatalf("iter %d: converted X25519 public key does not match scalar-derived public key", i)
		}

		newSecret, err := GenerateGroupSecret()
		if err != nil {
			t.Fatalf("GenerateGroupSecret: %v", err)
		}
		env, err := SealKeyRotationEnvelope("group-ed25519", uint64(i+2), xPub, newSecret)
		if err != nil {
			t.Fatalf("SealKeyRotationEnvelope: %v", err)
		}
		opened, err := OpenKeyRotationEnvelope(xPriv, env)
		if err != nil {
			t.Fatalf("OpenKeyRotationEnvelope: %v", err)
		}
		if !bytes.Equal(opened, newSecret) {
			t.Fatalf("iter %d: unwrapped secret mismatch", i)
		}
		if _, err := OpenKeyRotationEnvelope(otherXPriv, env); err == nil {
			t.Fatalf("iter %d: unauthorized peer decrypted envelope", i)
		}
	}

	if _, err := Ed25519PublicToX25519([]byte("short")); err == nil {
		t.Fatal("expected error for invalid Ed25519 public key length")
	}
	if _, err := Ed25519PrivateToX25519([]byte("short")); err == nil {
		t.Fatal("expected error for invalid Ed25519 private key length")
	}
}
