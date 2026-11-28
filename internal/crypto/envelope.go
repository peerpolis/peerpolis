package crypto

import (
	"crypto/ecdh"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/crypto/chacha20poly1305"
)

const (
	// GroupSecretSize is the 32-byte symmetric epoch key length for XChaCha20-Poly1305.
	GroupSecretSize = chacha20poly1305.KeySize
	// XChaChaNonceSize is the 24-byte nonce length for XChaCha20-Poly1305.
	XChaChaNonceSize = chacha20poly1305.NonceSizeX
)

// GenerateGroupSecret generates a cryptographically random 32-byte GroupSecret.
func GenerateGroupSecret() ([]byte, error) {
	secret := make([]byte, GroupSecretSize)
	if _, err := rand.Read(secret); err != nil {
		return nil, fmt.Errorf("generate group secret: %w", err)
	}
	return secret, nil
}

func groupEnvelopeAAD(groupID string, keyEpoch uint64) []byte {
	const prefix = "peerpolis:envelope:v1:"
	aad := make([]byte, 0, len(prefix)+len(groupID)+1+8)
	aad = append(aad, prefix...)
	aad = append(aad, groupID...)
	aad = append(aad, ':')
	aad = binary.BigEndian.AppendUint64(aad, keyEpoch)
	return aad
}

// SealGroupEnvelope encrypts plaintext into an EncryptedGroupEnvelope using XChaCha20-Poly1305.
// The group_id and key_epoch are cryptographically bound via AEAD Additional Authenticated Data (AAD).
func SealGroupEnvelope(
	groupID string,
	keyEpoch uint64,
	groupSecret []byte,
	plaintext []byte,
) (*pbv1.EncryptedGroupEnvelope, error) {
	if groupID == "" {
		return nil, errors.New("seal group envelope: empty group_id")
	}
	if len(groupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("seal group envelope: invalid group secret length %d", len(groupSecret))
	}

	aead, err := chacha20poly1305.NewX(groupSecret)
	if err != nil {
		return nil, fmt.Errorf("seal group envelope: init cipher: %w", err)
	}

	nonce := make([]byte, XChaChaNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("seal group envelope: generate nonce: %w", err)
	}

	aad := groupEnvelopeAAD(groupID, keyEpoch)
	ciphertext := aead.Seal(nil, nonce, plaintext, aad)

	return &pbv1.EncryptedGroupEnvelope{
		GroupId:    groupID,
		KeyEpoch:   keyEpoch,
		Nonce:      nonce,
		Ciphertext: ciphertext,
	}, nil
}

// OpenGroupEnvelope decrypts and authenticates an EncryptedGroupEnvelope using groupSecret.
func OpenGroupEnvelope(env *pbv1.EncryptedGroupEnvelope, groupSecret []byte) ([]byte, error) {
	if env == nil {
		return nil, errors.New("open group envelope: nil envelope")
	}
	if env.GroupId == "" {
		return nil, errors.New("open group envelope: empty group_id")
	}
	if len(groupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("open group envelope: invalid group secret length %d", len(groupSecret))
	}
	if len(env.Nonce) != XChaChaNonceSize {
		return nil, fmt.Errorf("open group envelope: invalid nonce length %d", len(env.Nonce))
	}

	aead, err := chacha20poly1305.NewX(groupSecret)
	if err != nil {
		return nil, fmt.Errorf("open group envelope: init cipher: %w", err)
	}

	aad := groupEnvelopeAAD(env.GroupId, env.KeyEpoch)
	plaintext, err := aead.Open(nil, env.Nonce, env.Ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("open group envelope: authentication failed: %w", err)
	}
	return plaintext, nil
}

// KeyRotationEnvelope carries a rotated GroupSecret encrypted pairwise to a member's X25519 key.
type KeyRotationEnvelope struct {
	GroupID         string
	KeyEpoch        uint64
	EphemeralPubKey []byte
	Nonce           []byte
	Ciphertext      []byte
}

// GenerateX25519KeyPair generates an X25519 keypair for pairwise GroupSecret key rotation envelopes.
func GenerateX25519KeyPair() (*ecdh.PrivateKey, error) {
	priv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate x25519 keypair: %w", err)
	}
	return priv, nil
}

func deriveKeyRotationAEADKey(sharedSecret, ephemPub, recipientPub []byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("peerpolis:keyrot:v1:"))
	_, _ = h.Write(sharedSecret)
	_, _ = h.Write(ephemPub)
	_, _ = h.Write(recipientPub)
	var key [32]byte
	h.Sum(key[:0])
	return key
}

func keyRotationAAD(groupID string, keyEpoch uint64) []byte {
	const prefix = "peerpolis:keyrot-aad:v1:"
	aad := make([]byte, 0, len(prefix)+len(groupID)+1+8)
	aad = append(aad, prefix...)
	aad = append(aad, groupID...)
	aad = append(aad, ':')
	aad = binary.BigEndian.AppendUint64(aad, keyEpoch)
	return aad
}

// SealKeyRotationEnvelope encrypts newGroupSecret to recipientPub using ephemeral X25519 ECDH
// and XChaCha20-Poly1305.
func SealKeyRotationEnvelope(
	groupID string,
	newEpoch uint64,
	recipientPub *ecdh.PublicKey,
	newGroupSecret []byte,
) (*KeyRotationEnvelope, error) {
	if groupID == "" {
		return nil, errors.New("seal key rotation: empty group_id")
	}
	if recipientPub == nil || recipientPub.Curve() != ecdh.X25519() {
		return nil, errors.New("seal key rotation: invalid x25519 recipient public key")
	}
	if len(newGroupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("seal key rotation: invalid group secret length %d", len(newGroupSecret))
	}

	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("seal key rotation: generate ephemeral key: %w", err)
	}
	shared, err := ephemPriv.ECDH(recipientPub)
	if err != nil {
		return nil, fmt.Errorf("seal key rotation: ecdh: %w", err)
	}
	defer zeroBytes(shared)

	ephemPubBytes := ephemPriv.PublicKey().Bytes()
	wrapKey := deriveKeyRotationAEADKey(shared, ephemPubBytes, recipientPub.Bytes())
	defer zeroBytes(wrapKey[:])

	aead, err := chacha20poly1305.NewX(wrapKey[:])
	if err != nil {
		return nil, fmt.Errorf("seal key rotation: init cipher: %w", err)
	}

	nonce := make([]byte, XChaChaNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("seal key rotation: generate nonce: %w", err)
	}

	ciphertext := aead.Seal(nil, nonce, newGroupSecret, keyRotationAAD(groupID, newEpoch))
	return &KeyRotationEnvelope{
		GroupID:         groupID,
		KeyEpoch:        newEpoch,
		EphemeralPubKey: ephemPubBytes,
		Nonce:           nonce,
		Ciphertext:      ciphertext,
	}, nil
}

// OpenKeyRotationEnvelope decrypts a rotated GroupSecret using recipientPriv.
func OpenKeyRotationEnvelope(recipientPriv *ecdh.PrivateKey, env *KeyRotationEnvelope) ([]byte, error) {
	if recipientPriv == nil || recipientPriv.Curve() != ecdh.X25519() {
		return nil, errors.New("open key rotation: invalid x25519 recipient private key")
	}
	if env == nil {
		return nil, errors.New("open key rotation: nil envelope")
	}
	if env.GroupID == "" {
		return nil, errors.New("open key rotation: empty group_id")
	}
	if len(env.Nonce) != XChaChaNonceSize {
		return nil, fmt.Errorf("open key rotation: invalid nonce length %d", len(env.Nonce))
	}

	ephemPub, err := ecdh.X25519().NewPublicKey(env.EphemeralPubKey)
	if err != nil {
		return nil, fmt.Errorf("open key rotation: parse ephemeral public key: %w", err)
	}
	shared, err := recipientPriv.ECDH(ephemPub)
	if err != nil {
		return nil, fmt.Errorf("open key rotation: ecdh: %w", err)
	}
	defer zeroBytes(shared)

	wrapKey := deriveKeyRotationAEADKey(shared, env.EphemeralPubKey, recipientPriv.PublicKey().Bytes())
	defer zeroBytes(wrapKey[:])

	aead, err := chacha20poly1305.NewX(wrapKey[:])
	if err != nil {
		return nil, fmt.Errorf("open key rotation: init cipher: %w", err)
	}

	secret, err := aead.Open(nil, env.Nonce, env.Ciphertext, keyRotationAAD(env.GroupID, env.KeyEpoch))
	if err != nil {
		return nil, fmt.Errorf("open key rotation: authentication failed: %w", err)
	}
	if len(secret) != GroupSecretSize {
		return nil, fmt.Errorf("open key rotation: unexpected decrypted secret length %d", len(secret))
	}
	return secret, nil
}
