package crypto

import (
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"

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
	return domainEnvelopeAAD("peerpolis:envelope:v1:", groupID, keyEpoch)
}

func sessionEnvelopeAAD(groupID string, keyEpoch uint64) []byte {
	return domainEnvelopeAAD("peerpolis:session:v1:", groupID, keyEpoch)
}

func domainEnvelopeAAD(prefix, groupID string, keyEpoch uint64) []byte {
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
	return sealDomainEnvelope("seal group envelope", groupEnvelopeAAD(groupID, keyEpoch), groupID, keyEpoch, groupSecret, plaintext)
}

// SealSessionEnvelope encrypts a serialized SessionEnvelope into an EncryptedGroupEnvelope using
// XChaCha20-Poly1305 with a session-specific AAD domain separator so control-plane and session
// ciphertexts cannot be replayed across topics.
func SealSessionEnvelope(
	groupID string,
	keyEpoch uint64,
	groupSecret []byte,
	plaintext []byte,
) (*pbv1.EncryptedGroupEnvelope, error) {
	return sealDomainEnvelope("seal session envelope", sessionEnvelopeAAD(groupID, keyEpoch), groupID, keyEpoch, groupSecret, plaintext)
}

func sealDomainEnvelope(
	op string,
	aad []byte,
	groupID string,
	keyEpoch uint64,
	groupSecret []byte,
	plaintext []byte,
) (*pbv1.EncryptedGroupEnvelope, error) {
	if groupID == "" {
		return nil, fmt.Errorf("%s: empty group_id", op)
	}
	if len(groupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("%s: invalid group secret length %d", op, len(groupSecret))
	}

	aead, err := chacha20poly1305.NewX(groupSecret)
	if err != nil {
		return nil, fmt.Errorf("%s: init cipher: %w", op, err)
	}

	nonce := make([]byte, XChaChaNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("%s: generate nonce: %w", op, err)
	}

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
	return openDomainEnvelope("open group envelope", groupEnvelopeAAD(env.GroupId, env.KeyEpoch), env, groupSecret)
}

// OpenSessionEnvelope decrypts and authenticates an EncryptedGroupEnvelope sealed by SealSessionEnvelope.
func OpenSessionEnvelope(env *pbv1.EncryptedGroupEnvelope, groupSecret []byte) ([]byte, error) {
	if env == nil {
		return nil, errors.New("open session envelope: nil envelope")
	}
	return openDomainEnvelope("open session envelope", sessionEnvelopeAAD(env.GroupId, env.KeyEpoch), env, groupSecret)
}

func openDomainEnvelope(
	op string,
	aad []byte,
	env *pbv1.EncryptedGroupEnvelope,
	groupSecret []byte,
) ([]byte, error) {
	if env.GroupId == "" {
		return nil, fmt.Errorf("%s: empty group_id", op)
	}
	if len(groupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("%s: invalid group secret length %d", op, len(groupSecret))
	}
	if len(env.Nonce) != XChaChaNonceSize {
		return nil, fmt.Errorf("%s: invalid nonce length %d", op, len(env.Nonce))
	}

	aead, err := chacha20poly1305.NewX(groupSecret)
	if err != nil {
		return nil, fmt.Errorf("%s: init cipher: %w", op, err)
	}

	plaintext, err := aead.Open(nil, env.Nonce, env.Ciphertext, aad)
	if err != nil {
		return nil, fmt.Errorf("%s: authentication failed: %w", op, err)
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

// ed25519FieldPrime is p = 2^255 - 19.
var ed25519FieldPrime = func() *big.Int {
	p := new(big.Int).Lsh(big.NewInt(1), 255)
	return p.Sub(p, big.NewInt(19))
}()

// Ed25519PublicToX25519 converts an Ed25519 public key into its birationally equivalent
// Montgomery X25519 public key (u = (1 + y) / (1 - y) mod p) in pure Go.
func Ed25519PublicToX25519(edPub ed25519.PublicKey) (*ecdh.PublicKey, error) {
	if len(edPub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("ed25519 to x25519 pub: invalid key length %d", len(edPub))
	}
	// Ed25519 encoding stores y in little-endian with sign bit in the top bit of byte 31.
	var yLE [32]byte
	copy(yLE[:], edPub)
	yLE[31] &= 0x7F

	// Reverse to big-endian for math/big.
	var yBE [32]byte
	for i := 0; i < 32; i++ {
		yBE[i] = yLE[31-i]
	}
	y := new(big.Int).SetBytes(yBE[:])
	if y.Cmp(ed25519FieldPrime) >= 0 {
		return nil, errors.New("ed25519 to x25519 pub: y coordinate out of field range")
	}

	one := big.NewInt(1)
	num := new(big.Int).Add(one, y)
	num.Mod(num, ed25519FieldPrime)

	den := new(big.Int).Sub(one, y)
	den.Mod(den, ed25519FieldPrime)
	denInv := new(big.Int).ModInverse(den, ed25519FieldPrime)
	if denInv == nil {
		return nil, errors.New("ed25519 to x25519 pub: singular point y=1")
	}

	u := new(big.Int).Mul(num, denInv)
	u.Mod(u, ed25519FieldPrime)

	uBE := make([]byte, 32)
	u.FillBytes(uBE)
	uLE := make([]byte, 32)
	for i := 0; i < 32; i++ {
		uLE[i] = uBE[31-i]
	}
	return ecdh.X25519().NewPublicKey(uLE)
}

// Ed25519PrivateToX25519 derives the matching X25519 private key from an Ed25519 private key seed.
func Ed25519PrivateToX25519(edPriv ed25519.PrivateKey) (*ecdh.PrivateKey, error) {
	if len(edPriv) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("ed25519 to x25519 priv: invalid key length %d", len(edPriv))
	}
	h := sha512.Sum512(edPriv.Seed())
	var scalar [32]byte
	copy(scalar[:], h[:32])
	defer zeroBytes(scalar[:])
	return ecdh.X25519().NewPrivateKey(scalar[:])
}
