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
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
	"google.golang.org/protobuf/proto"
)

const (
	multihashCodeSHA256 byte = 0x12
	multihashLenSHA256  byte = 0x20

	userKeyEncVersion byte = 0x01
	userKeySaltSize        = 16
	argon2Time             = 3
	argon2MemoryKiB        = 64 * 1024
	argon2Threads          = 4
	argon2KeyLen           = 32
)

var userKeyEncAAD = []byte("peerpolis:userkey:v1")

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

// Identity holds a device's UserKey, NodeKey, and signed DeviceCertificate.
// It satisfies the IdentityProvider interface defined in SPEC.md Section 6.2.
type Identity struct {
	userPriv   ed25519.PrivateKey
	nodePriv   ed25519.PrivateKey
	userID     string
	nodePeerID string
	deviceCert *pbv1.DeviceCertificate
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
	nodePub, nodePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate node key: %w", err)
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

	return newIdentityFromKeys(userPriv, nodePriv, cert)
}

func newIdentityFromKeys(userPriv, nodePriv ed25519.PrivateKey, cert *pbv1.DeviceCertificate) (*Identity, error) {
	userPub := userPriv.Public().(ed25519.PublicKey)
	nodePub := nodePriv.Public().(ed25519.PublicKey)

	userID, err := DeriveUserID(userPub)
	if err != nil {
		return nil, err
	}
	nodeID, err := DeriveNodeID(nodePub)
	if err != nil {
		return nil, err
	}

	return &Identity{
		userPriv:   append(ed25519.PrivateKey(nil), userPriv...),
		nodePriv:   append(ed25519.PrivateKey(nil), nodePriv...),
		userID:     userID,
		nodePeerID: nodeID,
		deviceCert: proto.Clone(cert).(*pbv1.DeviceCertificate),
	}, nil
}

// NewDeviceCertificate creates and signs a DeviceCertificate delegating nodePub to userPriv.
func NewDeviceCertificate(
	userPriv ed25519.PrivateKey,
	nodePub ed25519.PublicKey,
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
	if deviceName == "" {
		return nil, errors.New("new device cert: device name must not be empty")
	}
	if issuedAt <= 0 {
		return nil, errors.New("new device cert: issued_at must be positive")
	}
	if expiresAt != 0 && expiresAt < issuedAt {
		return nil, errors.New("new device cert: expires_at cannot precede issued_at")
	}

	userPub := userPriv.Public().(ed25519.PublicKey)
	cert := &pbv1.DeviceCertificate{
		UserPubKey: append([]byte(nil), userPub...),
		NodePubKey: append([]byte(nil), nodePub...),
		DeviceName: deviceName,
		IssuedAt:   issuedAt,
		ExpiresAt:  expiresAt,
	}

	canonical, err := CanonicalDeviceCertBytes(cert)
	if err != nil {
		return nil, fmt.Errorf("new device cert: %w", err)
	}
	cert.UserSignature = ed25519.Sign(userPriv, canonical)
	return cert, nil
}

// VerifyDeviceCertificate checks structural validity, expiration at now, and the Ed25519 signature.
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
	if len(cert.UserSignature) != ed25519.SignatureSize {
		return errors.New("verify device cert: invalid user_signature length")
	}
	if cert.DeviceName == "" {
		return errors.New("verify device cert: empty device_name")
	}
	if cert.IssuedAt <= 0 {
		return errors.New("verify device cert: non-positive issued_at")
	}
	if cert.ExpiresAt != 0 {
		if cert.ExpiresAt < cert.IssuedAt {
			return errors.New("verify device cert: expires_at precedes issued_at")
		}
		if now.UTC().Unix() > cert.ExpiresAt {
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

// UserID returns the canonical UserID for this identity.
func (id *Identity) UserID() string {
	return id.userID
}

// NodePeerID returns the device NodeID / PeerID string.
func (id *Identity) NodePeerID() string {
	return id.nodePeerID
}

// UserPublicKey returns a copy of the Ed25519 UserPubKey.
func (id *Identity) UserPublicKey() ed25519.PublicKey {
	pub := id.userPriv.Public().(ed25519.PublicKey)
	return append(ed25519.PublicKey(nil), pub...)
}

// NodePublicKey returns a copy of the Ed25519 NodePubKey.
func (id *Identity) NodePublicKey() ed25519.PublicKey {
	pub := id.nodePriv.Public().(ed25519.PublicKey)
	return append(ed25519.PublicKey(nil), pub...)
}

// NodePrivateKey returns a copy of the device's Ed25519 NodePrivKey for libp2p host identity wiring.
func (id *Identity) NodePrivateKey() ed25519.PrivateKey {
	return append(ed25519.PrivateKey(nil), id.nodePriv...)
}

// SignGroupEvent populates ev.AuthorUserKey, ev.EventId, and ev.Signature using the master UserKey.
func (id *Identity) SignGroupEvent(ev *pbv1.GroupEvent) error {
	return SignGroupEvent(id.userPriv, ev)
}

// SignGroupContract signs c deterministically using the master UserKey.
func (id *Identity) SignGroupContract(c *pbv1.GroupContract) error {
	return SignGroupContract(id.userPriv, c)
}

// SignContentManifest populates m.OwnerUserKey, m.ManifestId, and m.OwnerSignature using the master UserKey.
func (id *Identity) SignContentManifest(m *pbv1.ContentManifest) error {
	return SignContentManifest(id.userPriv, m)
}

// SignPrivatePEXAnnouncement signs ann deterministically using the device NodeKey.
func (id *Identity) SignPrivatePEXAnnouncement(ann *pbv1.PrivatePEXAnnouncement) error {
	return SignPrivatePEXAnnouncement(id.nodePriv, ann)
}

// SignChannel signs ch deterministically using the master UserKey.
func (id *Identity) SignChannel(ch *pbv1.Channel) error {
	return SignChannel(id.userPriv, ch)
}

// SignChannelRelease populates rel.MaintainerPubKey, rel.ReleaseId, and rel.MaintainerSignature
// deterministically using the master UserKey.
func (id *Identity) SignChannelRelease(rel *pbv1.ChannelReleaseEvent) error {
	return SignChannelRelease(id.userPriv, rel)
}

// SignStorageAuditResponse signs resp deterministically using the master UserKey.
func (id *Identity) SignStorageAuditResponse(resp *pbv1.StorageAuditResponse) error {
	return SignStorageAuditResponse(id.userPriv, resp)
}

// SignBloomFilterSummary signs summary deterministically using the device NodeKey.
func (id *Identity) SignBloomFilterSummary(summary *pbv1.BloomFilterSummary) error {
	return SignBloomFilterSummary(id.nodePriv, summary)
}

// DeriveDeviceIdentity mints a new device NodeKey and signed DeviceCertificate under the same UserKey.
// Two devices created from the same UserKey automatically authenticate into Tier 0 (Self-Group).
func (id *Identity) DeriveDeviceIdentity(deviceName string, now time.Time, ttl time.Duration) (*Identity, error) {
	if deviceName == "" {
		return nil, errors.New("derive device identity: device name must not be empty")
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
	cert, err := NewDeviceCertificate(id.userPriv, nodePub, deviceName, issuedAt, expiresAt)
	if err != nil {
		return nil, fmt.Errorf("derive device identity: %w", err)
	}
	return newIdentityFromKeys(id.userPriv, nodePriv, cert)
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

// DeriveSelfGroupSecret deterministically derives the 32-byte Tier 0 GroupSecret from the UserKey seed.
// Only devices holding the user's private UserKey can compute this secret.
func (id *Identity) DeriveSelfGroupSecret() ([]byte, error) {
	if len(id.userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("derive self group secret: invalid user private key")
	}
	mac := hmac.New(sha256.New, id.userPriv.Seed())
	_, _ = mac.Write([]byte("peerpolis:self-group-secret:v1"))
	return mac.Sum(nil), nil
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
	return proto.Clone(id.deviceCert).(*pbv1.DeviceCertificate)
}

// SignAsUser signs payload using the master Ed25519 UserKey.
func (id *Identity) SignAsUser(payload []byte) ([]byte, error) {
	if len(id.userPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("sign as user: invalid user private key")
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

	encUserKey, err := EncryptUserKey(id.userPriv, passphrase)
	if err != nil {
		return fmt.Errorf("save identity files: %w", err)
	}
	certBytes, err := MarshalDeterministic(id.deviceCert)
	if err != nil {
		return fmt.Errorf("save identity files: marshal device cert: %w", err)
	}

	if err := writeFileAtomic(userKeyPath, encUserKey, 0o600); err != nil {
		return fmt.Errorf("save user key: %w", err)
	}
	if err := writeFileAtomic(nodeKeyPath, id.nodePriv.Seed(), 0o600); err != nil {
		return fmt.Errorf("save node key: %w", err)
	}
	if err := writeFileAtomic(certPath, certBytes, 0o644); err != nil {
		return fmt.Errorf("save device cert: %w", err)
	}
	return nil
}

// LoadIdentityFiles reads, decrypts, and cryptographically verifies identity files from disk.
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

	return newIdentityFromKeys(userPriv, nodePriv, cert)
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
