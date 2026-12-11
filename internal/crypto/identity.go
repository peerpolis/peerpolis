package crypto

import (
	"bytes"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
	"google.golang.org/protobuf/proto"
)

const (
	multihashCodeSHA256 byte = 0x12
	multihashLenSHA256  byte = 0x20

	userKeyEncVersion   byte = 0x01
	deviceKeyEncVersion byte = 0x01
	userKeySaltSize          = 16
	argon2Time               = 3
	argon2MemoryKiB          = 64 * 1024
	argon2Threads            = 4
	argon2KeyLen             = 32
)

var (
	userKeyEncAAD   = []byte("peerpolis:userkey:v1")
	deviceKeyEncAAD = []byte("peerpolis:devicekey:v1")
)

// MultihashSHA256 computes a SHA-256 multihash (0x12 0x20 || SHA256(data)).
func MultihashSHA256(data []byte) []byte {
	sum := sha256.Sum256(data)
	out := make([]byte, 2+len(sum))
	out[0] = multihashCodeSHA256
	out[1] = multihashLenSHA256
	copy(out[2:], sum[:])
	return out
}

// DeriveUserID computes the canonical UserID = hex(multihash(SHA256(UserPubKey))).
func DeriveUserID(userPubKey ed25519.PublicKey) (string, error) {
	if len(userPubKey) != ed25519.PublicKeySize {
		return "", fmt.Errorf("derive user id: invalid ed25519 public key length %d", len(userPubKey))
	}
	return hex.EncodeToString(MultihashSHA256(userPubKey)), nil
}

// DeriveNodeID computes a deterministic identifier for a device's Ed25519 NodePubKey.
func DeriveNodeID(nodePubKey ed25519.PublicKey) (string, error) {
	if len(nodePubKey) != ed25519.PublicKeySize {
		return "", fmt.Errorf("derive node id: invalid ed25519 public key length %d", len(nodePubKey))
	}
	return hex.EncodeToString(MultihashSHA256(nodePubKey)), nil
}

// Identity holds a device's UserKey (on root devices), NodeKey, delegated DeviceKey,
// and signed DeviceCertificate. It satisfies IdentityProvider in SPEC.md Section 6.2.
type Identity struct {
	mu              sync.RWMutex
	userPriv        ed25519.PrivateKey // 64 bytes on root devices; nil on paired/delegated devices
	userPub         ed25519.PublicKey  // 32 bytes (always populated)
	nodePriv        ed25519.PrivateKey // 64 bytes (libp2p PeerID key)
	devicePriv      ed25519.PrivateKey // 64 bytes (delegated signing key; defaults to nodePriv)
	userID          string
	nodePeerID      string
	deviceCert      *pbv1.DeviceCertificate
	selfGroupSecret []byte // Cached Tier 0 secret for paired/delegated devices
}

// GenerateIdentity creates a new Ed25519 UserKey, Ed25519 NodeKey, and signed DeviceCertificate.
// If ttl <= 0, the certificate has no expiration (expires_at = 0).
func GenerateIdentity(deviceName string, now time.Time, ttl time.Duration) (*Identity, error) {
	if deviceName == "" {
		return nil, errors.New("generate identity: device name must not be empty")
	}

	_, userPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate user key: %w", err)
	}
	return generateIdentityWithRootKey(userPriv, nil, deviceName, now, ttl)
}

// GenerateIdentityFromSeed deterministically derives the Ed25519 root UserKey from a 32-byte seed
// (e.g. decoded from a BIP-39 24-word mnemonic or Shamir social recovery) and mints a fresh NodeKey
// and DeviceCertificate.
func GenerateIdentityFromSeed(rootSeed []byte, deviceName string, now time.Time, ttl time.Duration) (*Identity, error) {
	if len(rootSeed) != ed25519.SeedSize {
		return nil, fmt.Errorf("generate identity from seed: invalid seed length %d", len(rootSeed))
	}
	if deviceName == "" {
		return nil, errors.New("generate identity from seed: device name must not be empty")
	}
	userPriv := ed25519.NewKeyFromSeed(rootSeed)
	return generateIdentityWithRootKey(userPriv, nil, deviceName, now, ttl)
}

func generateIdentityWithRootKey(userPriv, existingNodePriv ed25519.PrivateKey, deviceName string, now time.Time, ttl time.Duration) (*Identity, error) {
	var (
		nodePub  ed25519.PublicKey
		nodePriv ed25519.PrivateKey
		err      error
	)
	if len(existingNodePriv) == ed25519.PrivateKeySize {
		nodePriv = append(ed25519.PrivateKey(nil), existingNodePriv...)
		nodePub = nodePriv.Public().(ed25519.PublicKey)
	} else {
		nodePub, nodePriv, err = ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("generate node key: %w", err)
		}
	}

	issuedAt := now.UTC().Unix()
	var expiresAt int64
	if ttl > 0 {
		expiresAt = now.UTC().Add(ttl).Unix()
	}

	cert, err := NewDeviceCertificate(userPriv, nodePub, deviceName, issuedAt, expiresAt)
	if err != nil {
		return nil, fmt.Errorf("generate identity: %w", err)
	}

	return newIdentityFromKeys(userPriv, nodePriv, nodePriv, cert, nil)
}

// NewPairedIdentity constructs a delegated device Identity (without root UserPriv) backed by
// nodePriv (libp2p PeerID key), devicePriv (delegated signing key), a root-signed DeviceCertificate,
// and an optional Tier 0 selfGroupSecret.
func NewPairedIdentity(
	nodePriv ed25519.PrivateKey,
	devicePriv ed25519.PrivateKey,
	cert *pbv1.DeviceCertificate,
	selfGroupSecret []byte,
) (*Identity, error) {
	if len(nodePriv) != ed25519.PrivateKeySize {
		return nil, errors.New("new paired identity: invalid node private key length")
	}
	if len(devicePriv) != ed25519.PrivateKeySize {
		return nil, errors.New("new paired identity: invalid device private key length")
	}
	if cert == nil || len(cert.UserPubKey) != ed25519.PublicKeySize {
		return nil, errors.New("new paired identity: invalid certificate")
	}
	nodePub := nodePriv.Public().(ed25519.PublicKey)
	devPub := devicePriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(cert.NodePubKey, nodePub) {
		return nil, errors.New("new paired identity: certificate node_pub_key does not match node key")
	}
	if !bytes.Equal(EffectiveDevicePubKey(cert), devPub) {
		return nil, errors.New("new paired identity: certificate device_pub_key does not match device key")
	}
	if len(selfGroupSecret) != 0 && len(selfGroupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("new paired identity: invalid self_group_secret length %d", len(selfGroupSecret))
	}
	return newIdentityFromKeys(nil, nodePriv, devicePriv, cert, selfGroupSecret)
}

func newIdentityFromKeys(
	userPriv ed25519.PrivateKey,
	nodePriv ed25519.PrivateKey,
	devicePriv ed25519.PrivateKey,
	cert *pbv1.DeviceCertificate,
	selfGroupSecret []byte,
) (*Identity, error) {
	if len(nodePriv) != ed25519.PrivateKeySize {
		return nil, errors.New("new identity: invalid node private key")
	}
	if len(devicePriv) == 0 {
		devicePriv = nodePriv
	}
	if len(devicePriv) != ed25519.PrivateKeySize {
		return nil, errors.New("new identity: invalid device private key")
	}
	var userPub ed25519.PublicKey
	if len(userPriv) == ed25519.PrivateKeySize {
		userPub = userPriv.Public().(ed25519.PublicKey)
	} else if cert != nil && len(cert.UserPubKey) == ed25519.PublicKeySize {
		userPub = append(ed25519.PublicKey(nil), cert.UserPubKey...)
	} else {
		return nil, errors.New("new identity: missing user public key")
	}
	nodePub := nodePriv.Public().(ed25519.PublicKey)

	userID, err := DeriveUserID(userPub)
	if err != nil {
		return nil, err
	}
	nodeID, err := DeriveNodeID(nodePub)
	if err != nil {
		return nil, err
	}

	var uPrivCopy ed25519.PrivateKey
	if len(userPriv) == ed25519.PrivateKeySize {
		uPrivCopy = append(ed25519.PrivateKey(nil), userPriv...)
	}
	var selfSecCopy []byte
	if len(selfGroupSecret) == GroupSecretSize {
		selfSecCopy = append([]byte(nil), selfGroupSecret...)
	}

	return &Identity{
		userPriv:        uPrivCopy,
		userPub:         append(ed25519.PublicKey(nil), userPub...),
		nodePriv:        append(ed25519.PrivateKey(nil), nodePriv...),
		devicePriv:      append(ed25519.PrivateKey(nil), devicePriv...),
		userID:          userID,
		nodePeerID:      nodeID,
		deviceCert:      proto.Clone(cert).(*pbv1.DeviceCertificate),
		selfGroupSecret: selfSecCopy,
	}, nil
}

// EffectiveDevicePubKey returns the Ed25519 public key used for delegated device signatures
// (cert.DevicePubKey when set, falling back to cert.NodePubKey for legacy M0-M6 certificates).
func EffectiveDevicePubKey(cert *pbv1.DeviceCertificate) ed25519.PublicKey {
	if cert == nil {
		return nil
	}
	if len(cert.DevicePubKey) == ed25519.PublicKeySize {
		return ed25519.PublicKey(cert.DevicePubKey)
	}
	if len(cert.NodePubKey) == ed25519.PublicKeySize {
		return ed25519.PublicKey(cert.NodePubKey)
	}
	return nil
}

// EffectiveDeviceID returns the canonical device_id for cert (cert.DeviceId when set, else DeriveNodeID(cert.NodePubKey)).
func EffectiveDeviceID(cert *pbv1.DeviceCertificate) (string, error) {
	if cert == nil {
		return "", errors.New("effective device id: nil certificate")
	}
	derived, err := DeriveNodeID(ed25519.PublicKey(cert.NodePubKey))
	if err != nil {
		return "", err
	}
	if cert.DeviceId != "" && cert.DeviceId != derived {
		return "", fmt.Errorf("effective device id: device_id %q does not match node_pub_key %q", cert.DeviceId, derived)
	}
	return derived, nil
}

// NewDeviceCertificate creates and signs a DeviceCertificate delegating nodePub to userPriv.
func NewDeviceCertificate(
	userPriv ed25519.PrivateKey,
	nodePub ed25519.PublicKey,
	deviceName string,
	issuedAt int64,
	expiresAt int64,
) (*pbv1.DeviceCertificate, error) {
	return NewDelegatedDeviceCertificate(userPriv, nodePub, nil, deviceName, issuedAt, expiresAt)
}

// NewDelegatedDeviceCertificate creates and signs a DeviceCertificate binding userPriv -> nodePub
// and an optional distinct delegated devicePub (when devicePub is nil, nodePub is used).
func NewDelegatedDeviceCertificate(
	userPriv ed25519.PrivateKey,
	nodePub ed25519.PublicKey,
	devicePub ed25519.PublicKey,
	deviceName string,
	issuedAt int64,
	expiresAt int64,
) (*pbv1.DeviceCertificate, error) {
	if len(userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("new device cert: invalid user private key length")
	}
	if len(nodePub) != ed25519.PublicKeySize {
		return nil, errors.New("new device cert: invalid node public key length")
	}
	if len(devicePub) != 0 && len(devicePub) != ed25519.PublicKeySize {
		return nil, errors.New("new device cert: invalid device public key length")
	}
	if deviceName == "" {
		return nil, errors.New("new device cert: device name must not be empty")
	}
	if issuedAt <= 0 {
		return nil, errors.New("new device cert: issued_at must be positive")
	}
	if expiresAt != 0 && expiresAt < issuedAt {
		return nil, errors.New("new device cert: expires_at cannot precede issued_at")
	}

	deviceID, err := DeriveNodeID(nodePub)
	if err != nil {
		return nil, fmt.Errorf("new device cert: %w", err)
	}

	userPub := userPriv.Public().(ed25519.PublicKey)
	cert := &pbv1.DeviceCertificate{
		UserPubKey: append([]byte(nil), userPub...),
		NodePubKey: append([]byte(nil), nodePub...),
		DeviceName: deviceName,
		IssuedAt:   issuedAt,
		ExpiresAt:  expiresAt,
		DeviceId:   deviceID,
	}
	if len(devicePub) == ed25519.PublicKeySize {
		cert.DevicePubKey = append([]byte(nil), devicePub...)
	}

	canonical, err := CanonicalDeviceCertBytes(cert)
	if err != nil {
		return nil, fmt.Errorf("new device cert: %w", err)
	}
	cert.UserSignature = ed25519.Sign(userPriv, canonical)
	return cert, nil
}

// VerifyDeviceCertificate checks structural validity, expiration at now (if !now.IsZero()),
// canonical device_id consistency, and the root Ed25519 signature.
func VerifyDeviceCertificate(cert *pbv1.DeviceCertificate, now time.Time) error {
	if cert == nil {
		return errors.New("verify device cert: nil certificate")
	}
	if len(cert.UserPubKey) != ed25519.PublicKeySize {
		return errors.New("verify device cert: invalid user_pub_key length")
	}
	if len(cert.NodePubKey) != ed25519.PublicKeySize {
		return errors.New("verify device cert: invalid node_pub_key length")
	}
	if len(cert.DevicePubKey) != 0 && len(cert.DevicePubKey) != ed25519.PublicKeySize {
		return errors.New("verify device cert: invalid device_pub_key length")
	}
	if len(cert.UserSignature) != ed25519.SignatureSize {
		return errors.New("verify device cert: invalid user_signature length")
	}
	if cert.DeviceName == "" {
		return errors.New("verify device cert: empty device_name")
	}
	if cert.IssuedAt <= 0 {
		return errors.New("verify device cert: non-positive issued_at")
	}
	if cert.DeviceId != "" {
		derivedID, err := DeriveNodeID(ed25519.PublicKey(cert.NodePubKey))
		if err != nil {
			return fmt.Errorf("verify device cert: %w", err)
		}
		if cert.DeviceId != derivedID {
			return fmt.Errorf("verify device cert: device_id %q does not match node_pub_key %q", cert.DeviceId, derivedID)
		}
	}
	if cert.ExpiresAt != 0 {
		if cert.ExpiresAt < cert.IssuedAt {
			return errors.New("verify device cert: expires_at precedes issued_at")
		}
		if !now.IsZero() && now.UTC().Unix() > cert.ExpiresAt {
			return errors.New("verify device cert: certificate expired")
		}
	}

	canonical, err := CanonicalDeviceCertBytes(cert)
	if err != nil {
		return fmt.Errorf("verify device cert: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(cert.UserPubKey), canonical, cert.UserSignature) {
		return errors.New("verify device cert: invalid signature")
	}
	return nil
}

// AdoptPairedDevice atomically transitions this live Identity into a paired/delegated device
// bound to cert.UserPubKey without holding the root UserKey private seed.
func (id *Identity) AdoptPairedDevice(devicePriv ed25519.PrivateKey, cert *pbv1.DeviceCertificate, selfGroupSecret []byte) error {
	if len(devicePriv) != ed25519.PrivateKeySize {
		return errors.New("adopt paired device: invalid device private key")
	}
	if err := VerifyDeviceCertificate(cert, time.Now().UTC()); err != nil {
		return fmt.Errorf("adopt paired device: %w", err)
	}
	if len(selfGroupSecret) != 0 && len(selfGroupSecret) != GroupSecretSize {
		return fmt.Errorf("adopt paired device: invalid self_group_secret length %d", len(selfGroupSecret))
	}

	id.mu.Lock()
	defer id.mu.Unlock()

	nodePub := id.nodePriv.Public().(ed25519.PublicKey)
	devPub := devicePriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(cert.NodePubKey, nodePub) {
		return errors.New("adopt paired device: certificate node_pub_key does not match local node key")
	}
	if !bytes.Equal(EffectiveDevicePubKey(cert), devPub) {
		return errors.New("adopt paired device: certificate device_pub_key does not match device key")
	}

	newUserID, err := DeriveUserID(ed25519.PublicKey(cert.UserPubKey))
	if err != nil {
		return fmt.Errorf("adopt paired device: %w", err)
	}

	if len(id.userPriv) > 0 {
		zeroBytes(id.userPriv)
		id.userPriv = nil
	}
	if len(id.selfGroupSecret) > 0 {
		zeroBytes(id.selfGroupSecret)
		id.selfGroupSecret = nil
	}
	id.userPub = append(ed25519.PublicKey(nil), cert.UserPubKey...)
	id.userID = newUserID
	id.devicePriv = append(ed25519.PrivateKey(nil), devicePriv...)
	id.deviceCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	if len(selfGroupSecret) == GroupSecretSize {
		id.selfGroupSecret = append([]byte(nil), selfGroupSecret...)
	}
	return nil
}

// AdoptRecoveredRoot atomically replaces the local Identity's root UserKey with recoveredRootPriv
// while keeping the active NodeKey and minting/installing cert.
func (id *Identity) AdoptRecoveredRoot(recoveredRootPriv ed25519.PrivateKey, cert *pbv1.DeviceCertificate) error {
	if len(recoveredRootPriv) != ed25519.PrivateKeySize {
		return errors.New("adopt recovered root: invalid root private key")
	}
	if err := VerifyDeviceCertificate(cert, time.Now().UTC()); err != nil {
		return fmt.Errorf("adopt recovered root: %w", err)
	}

	rootPub := recoveredRootPriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(cert.UserPubKey, rootPub) {
		return errors.New("adopt recovered root: certificate user_pub_key does not match recovered root key")
	}
	newUserID, err := DeriveUserID(rootPub)
	if err != nil {
		return fmt.Errorf("adopt recovered root: %w", err)
	}

	id.mu.Lock()
	defer id.mu.Unlock()

	nodePub := id.nodePriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(cert.NodePubKey, nodePub) {
		return errors.New("adopt recovered root: certificate node_pub_key does not match local node key")
	}

	if len(id.userPriv) > 0 {
		zeroBytes(id.userPriv)
	}
	if len(id.selfGroupSecret) > 0 {
		zeroBytes(id.selfGroupSecret)
		id.selfGroupSecret = nil
	}
	id.userPriv = append(ed25519.PrivateKey(nil), recoveredRootPriv...)
	id.userPub = append(ed25519.PublicKey(nil), rootPub...)
	id.userID = newUserID
	id.devicePriv = append(ed25519.PrivateKey(nil), id.nodePriv...)
	id.deviceCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	return nil
}

// HasRootKey reports whether this device holds the master Ed25519 UserKey private key.
func (id *Identity) HasRootKey() bool {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return len(id.userPriv) == ed25519.PrivateKeySize
}

// UserSeed returns a defensive copy of the 32-byte Ed25519 root private seed (root devices only).
// Callers MUST zero the returned slice after use and MUST NEVER log it.
func (id *Identity) UserSeed() ([]byte, error) {
	id.mu.RLock()
	defer id.mu.RUnlock()
	if len(id.userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("user seed: device does not hold root user key")
	}
	seed := make([]byte, ed25519.SeedSize)
	copy(seed, id.userPriv.Seed())
	return seed, nil
}

// UserPrivateKey returns a defensive copy of the master Ed25519 UserPrivKey (root devices only).
func (id *Identity) UserPrivateKey() (ed25519.PrivateKey, error) {
	id.mu.RLock()
	defer id.mu.RUnlock()
	if len(id.userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("user private key: device does not hold root user key")
	}
	return append(ed25519.PrivateKey(nil), id.userPriv...), nil
}

// UserID returns the canonical UserID for this identity.
func (id *Identity) UserID() string {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return id.userID
}

// NodePeerID returns the canonical device NodeID string (DeriveNodeID(NodePubKey)).
func (id *Identity) NodePeerID() string {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return id.nodePeerID
}

// DeviceID returns the canonical device_id string for this device.
func (id *Identity) DeviceID() string {
	return id.NodePeerID()
}

// UserPublicKey returns a copy of the Ed25519 UserPubKey.
// DeviceName returns the display name from the device certificate (empty when
// the identity has no certificate yet). Used by cross-device continuity (M37.1)
// so the daemon, not the client, owns the published device label.
func (id *Identity) DeviceName() string {
	if id == nil {
		return ""
	}
	id.mu.RLock()
	defer id.mu.RUnlock()
	if id.deviceCert == nil {
		return ""
	}
	return strings.TrimSpace(id.deviceCert.DeviceName)
}

func (id *Identity) UserPublicKey() ed25519.PublicKey {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return append(ed25519.PublicKey(nil), id.userPub...)
}

// NodePublicKey returns a copy of the Ed25519 NodePubKey.
func (id *Identity) NodePublicKey() ed25519.PublicKey {
	id.mu.RLock()
	defer id.mu.RUnlock()
	pub := id.nodePriv.Public().(ed25519.PublicKey)
	return append(ed25519.PublicKey(nil), pub...)
}

// NodePrivateKey returns a copy of the device's Ed25519 NodePrivKey for libp2p host identity wiring.
func (id *Identity) NodePrivateKey() ed25519.PrivateKey {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return append(ed25519.PrivateKey(nil), id.nodePriv...)
}

// DevicePublicKey returns a copy of the device's delegated Ed25519 signing public key.
func (id *Identity) DevicePublicKey() ed25519.PublicKey {
	id.mu.RLock()
	defer id.mu.RUnlock()
	pub := id.devicePriv.Public().(ed25519.PublicKey)
	return append(ed25519.PublicKey(nil), pub...)
}

// DevicePrivateKey returns a copy of the device's delegated Ed25519 signing private key.
func (id *Identity) DevicePrivateKey() ed25519.PrivateKey {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return append(ed25519.PrivateKey(nil), id.devicePriv...)
}

// SignGroupEvent populates ev.AuthorUserKey, ev.AuthorDeviceId, ev.AuthorDeviceCert, ev.EventId,
// and signs with the root UserKey (when available) and/or the delegated DeviceKey.
func (id *Identity) SignGroupEvent(ev *pbv1.GroupEvent) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	devicePriv := append(ed25519.PrivateKey(nil), id.devicePriv...)
	cert := proto.Clone(id.deviceCert).(*pbv1.DeviceCertificate)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	defer zeroBytes(devicePriv)

	if len(userPriv) == ed25519.PrivateKeySize {
		return SignGroupEventWithDevice(userPriv, devicePriv, cert, ev)
	}
	return SignGroupEventDelegated(devicePriv, cert, ev)
}

// SignGroupContract signs c deterministically using the master UserKey.
func (id *Identity) SignGroupContract(c *pbv1.GroupContract) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	return SignGroupContract(userPriv, c)
}

// SignContentManifest populates m.OwnerUserKey, m.ManifestId, and m.OwnerSignature using the master UserKey.
func (id *Identity) SignContentManifest(m *pbv1.ContentManifest) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	return SignContentManifest(userPriv, m)
}

// SignPrivatePEXAnnouncement signs ann deterministically using the device NodeKey.
func (id *Identity) SignPrivatePEXAnnouncement(ann *pbv1.PrivatePEXAnnouncement) error {
	id.mu.RLock()
	nodePriv := append(ed25519.PrivateKey(nil), id.nodePriv...)
	id.mu.RUnlock()
	defer zeroBytes(nodePriv)
	return SignPrivatePEXAnnouncement(nodePriv, ann)
}

// SignChannel signs ch deterministically using the master UserKey.
func (id *Identity) SignChannel(ch *pbv1.Channel) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	return SignChannel(userPriv, ch)
}

// SignChannelRelease populates rel.MaintainerPubKey, rel.ReleaseId, and rel.MaintainerSignature
// deterministically using the master UserKey.
func (id *Identity) SignChannelRelease(rel *pbv1.ChannelReleaseEvent) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	return SignChannelRelease(userPriv, rel)
}

// SignStorageAuditResponse signs resp deterministically using the master UserKey.
func (id *Identity) SignStorageAuditResponse(resp *pbv1.StorageAuditResponse) error {
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	return SignStorageAuditResponse(userPriv, resp)
}

// SignBloomFilterSummary signs summary deterministically using the device NodeKey.
func (id *Identity) SignBloomFilterSummary(summary *pbv1.BloomFilterSummary) error {
	id.mu.RLock()
	nodePriv := append(ed25519.PrivateKey(nil), id.nodePriv...)
	id.mu.RUnlock()
	defer zeroBytes(nodePriv)
	return SignBloomFilterSummary(nodePriv, summary)
}

// SignSessionEnvelope signs env deterministically using the device's delegated Ed25519 signing key
// and attaches the root-signed DeviceCertificate.
func (id *Identity) SignSessionEnvelope(env *pbv1.SessionEnvelope) error {
	id.mu.RLock()
	devicePriv := append(ed25519.PrivateKey(nil), id.devicePriv...)
	cert := proto.Clone(id.deviceCert).(*pbv1.DeviceCertificate)
	id.mu.RUnlock()
	defer zeroBytes(devicePriv)
	return SignSessionEnvelope(devicePriv, cert, env)
}

// DeriveDeviceIdentity mints a new device NodeKey and signed DeviceCertificate under the same UserKey.
// Two devices created from the same UserKey automatically authenticate into Tier 0 (Self-Group).
func (id *Identity) DeriveDeviceIdentity(deviceName string, now time.Time, ttl time.Duration) (*Identity, error) {
	if deviceName == "" {
		return nil, errors.New("derive device identity: device name must not be empty")
	}
	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)

	if len(userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("derive device identity: device does not hold root user key")
	}
	nodePub, nodePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("derive device identity: generate node key: %w", err)
	}
	issuedAt := now.UTC().Unix()
	var expiresAt int64
	if ttl > 0 {
		expiresAt = now.UTC().Add(ttl).Unix()
	}
	cert, err := NewDeviceCertificate(userPriv, nodePub, deviceName, issuedAt, expiresAt)
	if err != nil {
		return nil, fmt.Errorf("derive device identity: %w", err)
	}
	return newIdentityFromKeys(userPriv, nodePriv, nodePriv, cert, nil)
}

// DeriveSelfGroupID deterministically computes the Tier 0 (Self-Group) GroupID for userPubKey.
func DeriveSelfGroupID(userPubKey ed25519.PublicKey) (string, error) {
	if len(userPubKey) != ed25519.PublicKeySize {
		return "", fmt.Errorf("derive self group id: invalid ed25519 public key length %d", len(userPubKey))
	}
	const domain = "peerpolis:self-group:v1:"
	buf := make([]byte, 0, len(domain)+len(userPubKey))
	buf = append(buf, domain...)
	buf = append(buf, userPubKey...)
	return hex.EncodeToString(MultihashSHA256(buf)), nil
}

// SelfGroupID returns the deterministic Tier 0 GroupID for this identity.
func (id *Identity) SelfGroupID() (string, error) {
	return DeriveSelfGroupID(id.UserPublicKey())
}

// DeriveSelfGroupSecret deterministically derives the 32-byte Tier 0 GroupSecret from the UserKey seed
// (or returns the paired device's cached Tier 0 secret received during pairing).
func (id *Identity) DeriveSelfGroupSecret() ([]byte, error) {
	id.mu.RLock()
	defer id.mu.RUnlock()

	if len(id.userPriv) == ed25519.PrivateKeySize {
		mac := hmac.New(sha256.New, id.userPriv.Seed())
		_, _ = mac.Write([]byte("peerpolis:self-group-secret:v1"))
		return mac.Sum(nil), nil
	}
	if len(id.selfGroupSecret) == GroupSecretSize {
		return append([]byte(nil), id.selfGroupSecret...), nil
	}
	return nil, errors.New("derive self group secret: missing user private key and cached self group secret")
}

// GenerateGroupID derives a fresh GroupID from a newly generated Ed25519 public key per SPEC.md Section 2.2.
func GenerateGroupID() (string, error) {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", fmt.Errorf("generate group id: %w", err)
	}
	return hex.EncodeToString(MultihashSHA256(pub)), nil
}

// GenerateChannelID derives a globally unique ChannelID from a fresh Ed25519 public key multihash.
func GenerateChannelID() (string, error) {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", fmt.Errorf("generate channel id: %w", err)
	}
	return hex.EncodeToString(MultihashSHA256(pub)), nil
}

// DeviceCertificate returns a defensive clone of the signed DeviceCertificate.
func (id *Identity) DeviceCertificate() *pbv1.DeviceCertificate {
	id.mu.RLock()
	defer id.mu.RUnlock()
	return proto.Clone(id.deviceCert).(*pbv1.DeviceCertificate)
}

// SignAsUser signs payload using the master Ed25519 UserKey.
func (id *Identity) SignAsUser(payload []byte) ([]byte, error) {
	id.mu.RLock()
	defer id.mu.RUnlock()
	if len(id.userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("sign as user: device does not hold root user private key")
	}
	return ed25519.Sign(id.userPriv, payload), nil
}

// VerifyUserSignature verifies an Ed25519 signature produced by pubKey over payload.
func (id *Identity) VerifyUserSignature(pubKey, payload, sig []byte) bool {
	if len(pubKey) != ed25519.PublicKeySize || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pubKey), payload, sig)
}

// DeriveSwarmAuthToken derives HMAC-SHA256(groupSecret, infoHashV2).
func (id *Identity) DeriveSwarmAuthToken(groupSecret, infoHashV2 []byte) []byte {
	return DeriveSwarmAuthToken(groupSecret, infoHashV2)
}

// DeriveRendezvousKey derives HMAC-SHA256(groupSecret, groupID || dayBucket).
func (id *Identity) DeriveRendezvousKey(groupSecret []byte, groupID string, dayBucket int64) []byte {
	return DeriveRendezvousKey(groupSecret, groupID, dayBucket)
}

// EncryptUserKey encrypts an Ed25519 UserKey using Argon2id and XChaCha20-Poly1305.
// Wire format: version(1) || salt(16) || nonce(24) || ciphertext(seed(32) + tag(16)).
func EncryptUserKey(userPriv ed25519.PrivateKey, passphrase []byte) ([]byte, error) {
	if len(userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("encrypt user key: invalid ed25519 private key length")
	}
	if len(passphrase) == 0 {
		return nil, errors.New("encrypt user key: passphrase must not be empty")
	}

	salt := make([]byte, userKeySaltSize)
	if _, err := rand.Read(salt); err != nil {
		return nil, fmt.Errorf("encrypt user key: generate salt: %w", err)
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("encrypt user key: generate nonce: %w", err)
	}

	key := argon2.IDKey(passphrase, salt, argon2Time, argon2MemoryKiB, argon2Threads, argon2KeyLen)
	defer zeroBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, fmt.Errorf("encrypt user key: init cipher: %w", err)
	}

	seed := userPriv.Seed()
	ciphertext := aead.Seal(nil, nonce, seed, userKeyEncAAD)

	out := make([]byte, 0, 1+len(salt)+len(nonce)+len(ciphertext))
	out = append(out, userKeyEncVersion)
	out = append(out, salt...)
	out = append(out, nonce...)
	out = append(out, ciphertext...)
	return out, nil
}

// DecryptUserKey decrypts a blob produced by EncryptUserKey and reconstructs the Ed25519 key.
func DecryptUserKey(blob []byte, passphrase []byte) (ed25519.PrivateKey, error) {
	headerLen := 1 + userKeySaltSize + chacha20poly1305.NonceSizeX
	if len(blob) < headerLen+ed25519.SeedSize+chacha20poly1305.Overhead {
		return nil, errors.New("decrypt user key: ciphertext too short")
	}
	if len(passphrase) == 0 {
		return nil, errors.New("decrypt user key: passphrase must not be empty")
	}
	if blob[0] != userKeyEncVersion {
		return nil, fmt.Errorf("decrypt user key: unsupported format version %d", blob[0])
	}

	salt := blob[1 : 1+userKeySaltSize]
	nonce := blob[1+userKeySaltSize : headerLen]
	ciphertext := blob[headerLen:]

	key := argon2.IDKey(passphrase, salt, argon2Time, argon2MemoryKiB, argon2Threads, argon2KeyLen)
	defer zeroBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, fmt.Errorf("decrypt user key: init cipher: %w", err)
	}

	seed, err := aead.Open(nil, nonce, ciphertext, userKeyEncAAD)
	if err != nil {
		return nil, fmt.Errorf("decrypt user key: authentication failed: %w", err)
	}
	defer zeroBytes(seed)

	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("decrypt user key: unexpected seed length %d", len(seed))
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// SaveIdentityFiles persists user.key.enc, node.key, and device.cert.pb with restrictive permissions.
func SaveIdentityFiles(userKeyPath, nodeKeyPath, certPath string, id *Identity, passphrase []byte) error {
	if id == nil {
		return errors.New("save identity files: nil identity")
	}

	id.mu.RLock()
	userPriv := append(ed25519.PrivateKey(nil), id.userPriv...)
	nodePriv := append(ed25519.PrivateKey(nil), id.nodePriv...)
	cert := proto.Clone(id.deviceCert).(*pbv1.DeviceCertificate)
	id.mu.RUnlock()
	defer zeroBytes(userPriv)
	defer zeroBytes(nodePriv)

	encUserKey, err := EncryptUserKey(userPriv, passphrase)
	if err != nil {
		return fmt.Errorf("save identity files: %w", err)
	}
	certBytes, err := MarshalDeterministic(cert)
	if err != nil {
		return fmt.Errorf("save identity files: marshal device cert: %w", err)
	}

	if err := writeFileAtomic(userKeyPath, encUserKey, 0o600); err != nil {
		return fmt.Errorf("save user key: %w", err)
	}
	if err := writeFileAtomic(nodeKeyPath, nodePriv.Seed(), 0o600); err != nil {
		return fmt.Errorf("save node key: %w", err)
	}
	if err := writeFileAtomic(certPath, certBytes, 0o644); err != nil {
		return fmt.Errorf("save device cert: %w", err)
	}
	return nil
}

// LoadIdentityFiles reads, decrypts, and cryptographically verifies root identity files from disk.
func LoadIdentityFiles(userKeyPath, nodeKeyPath, certPath string, passphrase []byte, now time.Time) (*Identity, error) {
	encUserKey, err := os.ReadFile(userKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read user key %q: %w", userKeyPath, err)
	}
	userPriv, err := DecryptUserKey(encUserKey, passphrase)
	if err != nil {
		return nil, fmt.Errorf("load identity files: %w", err)
	}

	nodeSeed, err := os.ReadFile(nodeKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read node key %q: %w", nodeKeyPath, err)
	}
	if len(nodeSeed) != ed25519.SeedSize {
		return nil, fmt.Errorf("load identity files: invalid node key seed length %d", len(nodeSeed))
	}
	nodePriv := ed25519.NewKeyFromSeed(nodeSeed)

	certBytes, err := os.ReadFile(certPath)
	if err != nil {
		return nil, fmt.Errorf("read device cert %q: %w", certPath, err)
	}
	cert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(certBytes, cert); err != nil {
		return nil, fmt.Errorf("unmarshal device cert %q: %w", certPath, err)
	}
	if err := VerifyDeviceCertificate(cert, now); err != nil {
		return nil, fmt.Errorf("load identity files: %w", err)
	}

	userPub := userPriv.Public().(ed25519.PublicKey)
	nodePub := nodePriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(cert.UserPubKey, userPub) {
		return nil, errors.New("load identity files: certificate user_pub_key does not match user key")
	}
	if !bytes.Equal(cert.NodePubKey, nodePub) {
		return nil, errors.New("load identity files: certificate node_pub_key does not match node key")
	}

	return newIdentityFromKeys(userPriv, nodePriv, nodePriv, cert, nil)
}

// EncryptPairedDeviceKey encrypts a paired device's delegated Ed25519 seed and Tier 0 selfGroupSecret
// using Argon2id and XChaCha20-Poly1305.
// Wire format: version(1) || salt(16) || nonce(24) || ciphertext(deviceSeed(32) || selfGroupSecret(32) + tag(16)).
func EncryptPairedDeviceKey(devicePriv ed25519.PrivateKey, selfGroupSecret []byte, passphrase []byte) ([]byte, error) {
	if len(devicePriv) != ed25519.PrivateKeySize {
		return nil, errors.New("encrypt paired device key: invalid device private key length")
	}
	if len(selfGroupSecret) != GroupSecretSize {
		return nil, fmt.Errorf("encrypt paired device key: invalid self_group_secret length %d", len(selfGroupSecret))
	}
	if len(passphrase) == 0 {
		return nil, errors.New("encrypt paired device key: passphrase must not be empty")
	}

	salt := make([]byte, userKeySaltSize)
	if _, err := rand.Read(salt); err != nil {
		return nil, fmt.Errorf("encrypt paired device key: generate salt: %w", err)
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("encrypt paired device key: generate nonce: %w", err)
	}

	key := argon2.IDKey(passphrase, salt, argon2Time, argon2MemoryKiB, argon2Threads, argon2KeyLen)
	defer zeroBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, fmt.Errorf("encrypt paired device key: init cipher: %w", err)
	}

	plain := make([]byte, ed25519.SeedSize+GroupSecretSize)
	copy(plain[:ed25519.SeedSize], devicePriv.Seed())
	copy(plain[ed25519.SeedSize:], selfGroupSecret)
	defer zeroBytes(plain)

	ciphertext := aead.Seal(nil, nonce, plain, deviceKeyEncAAD)
	out := make([]byte, 0, 1+len(salt)+len(nonce)+len(ciphertext))
	out = append(out, deviceKeyEncVersion)
	out = append(out, salt...)
	out = append(out, nonce...)
	out = append(out, ciphertext...)
	return out, nil
}

// DecryptPairedDeviceKey decrypts a blob created by EncryptPairedDeviceKey.
func DecryptPairedDeviceKey(blob []byte, passphrase []byte) (ed25519.PrivateKey, []byte, error) {
	headerLen := 1 + userKeySaltSize + chacha20poly1305.NonceSizeX
	if len(blob) < headerLen+ed25519.SeedSize+GroupSecretSize+chacha20poly1305.Overhead {
		return nil, nil, errors.New("decrypt paired device key: ciphertext too short")
	}
	if len(passphrase) == 0 {
		return nil, nil, errors.New("decrypt paired device key: passphrase must not be empty")
	}
	if blob[0] != deviceKeyEncVersion {
		return nil, nil, fmt.Errorf("decrypt paired device key: unsupported version %d", blob[0])
	}

	salt := blob[1 : 1+userKeySaltSize]
	nonce := blob[1+userKeySaltSize : headerLen]
	ciphertext := blob[headerLen:]

	key := argon2.IDKey(passphrase, salt, argon2Time, argon2MemoryKiB, argon2Threads, argon2KeyLen)
	defer zeroBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, nil, fmt.Errorf("decrypt paired device key: init cipher: %w", err)
	}
	plain, err := aead.Open(nil, nonce, ciphertext, deviceKeyEncAAD)
	if err != nil {
		return nil, nil, fmt.Errorf("decrypt paired device key: authentication failed: %w", err)
	}
	defer zeroBytes(plain)

	if len(plain) != ed25519.SeedSize+GroupSecretSize {
		return nil, nil, fmt.Errorf("decrypt paired device key: unexpected payload length %d", len(plain))
	}
	devPriv := ed25519.NewKeyFromSeed(plain[:ed25519.SeedSize])
	selfSecret := append([]byte(nil), plain[ed25519.SeedSize:]...)
	return devPriv, selfSecret, nil
}

// SavePairedDeviceFiles persists device.key.enc, node.key, and device.cert.pb for a paired/delegated device.
func SavePairedDeviceFiles(deviceKeyPath, nodeKeyPath, certPath string, id *Identity, passphrase []byte) error {
	if id == nil {
		return errors.New("save paired device files: nil identity")
	}
	selfSecret, err := id.DeriveSelfGroupSecret()
	if err != nil {
		return fmt.Errorf("save paired device files: %w", err)
	}
	defer zeroBytes(selfSecret)

	devPriv := id.DevicePrivateKey()
	defer zeroBytes(devPriv)
	nodePriv := id.NodePrivateKey()
	defer zeroBytes(nodePriv)

	encDeviceKey, err := EncryptPairedDeviceKey(devPriv, selfSecret, passphrase)
	if err != nil {
		return fmt.Errorf("save paired device files: %w", err)
	}
	certBytes, err := MarshalDeterministic(id.DeviceCertificate())
	if err != nil {
		return fmt.Errorf("save paired device files: marshal cert: %w", err)
	}

	if err := writeFileAtomic(deviceKeyPath, encDeviceKey, 0o600); err != nil {
		return fmt.Errorf("save device key: %w", err)
	}
	if err := writeFileAtomic(nodeKeyPath, nodePriv.Seed(), 0o600); err != nil {
		return fmt.Errorf("save node key: %w", err)
	}
	if err := writeFileAtomic(certPath, certBytes, 0o644); err != nil {
		return fmt.Errorf("save device cert: %w", err)
	}
	return nil
}

// LoadPairedDeviceFiles reads and verifies a paired/delegated device identity from disk.
func LoadPairedDeviceFiles(deviceKeyPath, nodeKeyPath, certPath string, passphrase []byte, now time.Time) (*Identity, error) {
	encDevKey, err := os.ReadFile(deviceKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read device key %q: %w", deviceKeyPath, err)
	}
	devPriv, selfSecret, err := DecryptPairedDeviceKey(encDevKey, passphrase)
	if err != nil {
		return nil, fmt.Errorf("load paired device files: %w", err)
	}

	nodeSeed, err := os.ReadFile(nodeKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read node key %q: %w", nodeKeyPath, err)
	}
	if len(nodeSeed) != ed25519.SeedSize {
		return nil, fmt.Errorf("load paired device files: invalid node key seed length %d", len(nodeSeed))
	}
	nodePriv := ed25519.NewKeyFromSeed(nodeSeed)

	certBytes, err := os.ReadFile(certPath)
	if err != nil {
		return nil, fmt.Errorf("read device cert %q: %w", certPath, err)
	}
	cert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(certBytes, cert); err != nil {
		return nil, fmt.Errorf("unmarshal device cert %q: %w", certPath, err)
	}
	if err := VerifyDeviceCertificate(cert, now); err != nil {
		return nil, fmt.Errorf("load paired device files: %w", err)
	}
	return NewPairedIdentity(nodePriv, devPriv, cert, selfSecret)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create dir %q: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".peerpolis-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp file to %q: %w", path, err)
	}
	cleanup = false
	return nil
}

func zeroBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
