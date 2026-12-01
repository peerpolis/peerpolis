package identity

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
	"golang.org/x/text/unicode/norm"
	"google.golang.org/protobuf/proto"
)

const (
	// RecoveryProtocolID is the libp2p stream protocol for Tier 1 social recovery share deposit and retrieval.
	RecoveryProtocolID protocol.ID = "/peerpolis/recovery/1.0.0"

	bip39EntropyBytes = 32 // 256 bits -> 8-bit checksum -> 24 English words
	bip39WordCount    = 24

	shamirIntegrityTagLen = 16 // 128-bit cryptographic integrity tag embedded inside split payload
	shamirMinThreshold    = 2
	shamirMaxShares       = 255
	socialShareVersion    = 1

	recoveryFramePutReq    byte = 0x01
	recoveryFramePutResp   byte = 0x02
	recoveryFrameFetchReq  byte = 0x03
	recoveryFrameFetchResp byte = 0x04

	maxRecoveryFrameBytes = 1024 * 1024 // 1 MiB
	recoveryStreamTimeout = 15 * time.Second
)

var (
	// ErrInvalidMnemonic indicates a malformed BIP-39 24-word mnemonic or failed checksum.
	ErrInvalidMnemonic = errors.New("identity: invalid BIP-39 mnemonic")
	// ErrShareIntegrityFailed indicates corrupted, tampered, or mismatched Shamir shares.
	ErrShareIntegrityFailed = errors.New("identity: shamir share integrity verification failed")
)

// ==========================================
// 1. BIP-39 24-WORD MNEMONIC (PURE GO, CGO_ENABLED=0)
// ==========================================

// EntropyToMnemonic encodes 32 bytes (256 bits) of entropy into a canonical 24-word English BIP-39 mnemonic
// with an 8-bit SHA-256 checksum.
func EntropyToMnemonic(entropy []byte) (string, error) {
	if len(entropy) != bip39EntropyBytes {
		return "", fmt.Errorf("%w: expected %d entropy bytes, got %d", ErrInvalidMnemonic, bip39EntropyBytes, len(entropy))
	}
	sum := sha256.Sum256(entropy)
	var buf [bip39EntropyBytes + 1]byte
	copy(buf[:bip39EntropyBytes], entropy)
	buf[bip39EntropyBytes] = sum[0] // 8-bit checksum for 256-bit entropy
	defer zeroBytes(buf[:])

	words := make([]string, bip39WordCount)
	bitPos := 0
	for i := 0; i < bip39WordCount; i++ {
		var idx uint16
		for b := 0; b < 11; b++ {
			byteIdx := bitPos / 8
			bitOffset := uint(7 - (bitPos % 8))
			idx = (idx << 1) | uint16((buf[byteIdx]>>bitOffset)&1)
			bitPos++
		}
		words[i] = bip39EnglishWordlist[idx]
	}
	return strings.Join(words, " "), nil
}

// MnemonicToEntropy validates a 24-word English BIP-39 mnemonic (word count, wordlist membership,
// and 8-bit SHA-256 checksum) and returns the original 32-byte (256-bit) entropy.
func MnemonicToEntropy(mnemonic string) ([]byte, error) {
	normalized := norm.NFKD.String(strings.TrimSpace(mnemonic))
	if normalized == "" {
		return nil, fmt.Errorf("%w: empty mnemonic", ErrInvalidMnemonic)
	}
	words := strings.Fields(strings.ToLower(normalized))
	if len(words) != bip39WordCount {
		return nil, fmt.Errorf("%w: expected %d words, got %d", ErrInvalidMnemonic, bip39WordCount, len(words))
	}

	var buf [bip39EntropyBytes + 1]byte
	defer zeroBytes(buf[:])

	bitPos := 0
	for i, w := range words {
		idx, ok := lookupBIP39Word(w)
		if !ok {
			return nil, fmt.Errorf("%w: unrecognized word at position %d", ErrInvalidMnemonic, i+1)
		}
		for b := 10; b >= 0; b-- {
			bit := byte((idx >> uint(b)) & 1)
			byteIdx := bitPos / 8
			bitOffset := uint(7 - (bitPos % 8))
			buf[byteIdx] |= bit << bitOffset
			bitPos++
		}
	}

	entropy := make([]byte, bip39EntropyBytes)
	copy(entropy, buf[:bip39EntropyBytes])
	gotChecksum := buf[bip39EntropyBytes]
	wantChecksum := sha256.Sum256(entropy)[0]
	if subtle.ConstantTimeByteEq(gotChecksum, wantChecksum) != 1 {
		zeroBytes(entropy)
		return nil, fmt.Errorf("%w: checksum mismatch", ErrInvalidMnemonic)
	}
	return entropy, nil
}

// ValidateMnemonic checks whether mnemonic is a valid 24-word English BIP-39 mnemonic.
func ValidateMnemonic(mnemonic string) error {
	entropy, err := MnemonicToEntropy(mnemonic)
	if err != nil {
		return err
	}
	zeroBytes(entropy)
	return nil
}

// DeriveRootKeyFromMnemonic deterministically derives the Ed25519 root identity keypair from a
// validated 24-word English BIP-39 mnemonic. Mapping 256-bit entropy directly to the 32-byte
// Ed25519 seed preserves 100% backward compatibility with existing M0-M6 user.key.enc identities.
func DeriveRootKeyFromMnemonic(mnemonic string) (ed25519.PrivateKey, error) {
	entropy, err := MnemonicToEntropy(mnemonic)
	if err != nil {
		return nil, err
	}
	defer zeroBytes(entropy)
	return ed25519.NewKeyFromSeed(entropy), nil
}

// ==========================================
// 2. SHAMIR'S SECRET SHARING OVER GF(256) (CONSTANT-TIME, INTEGRITY-PROTECTED)
// ==========================================

// RawShare represents one GF(256) Shamir share at non-zero coordinate Index in 1..255.
type RawShare struct {
	Index byte
	Data  []byte
}

// gfMul performs constant-time multiplication in GF(2^8) modulo x^8 + x^4 + x^3 + x + 1 (0x11B).
// Executes exactly 8 iterations with bitmasks and zero secret-dependent branches or table lookups.
func gfMul(a, b byte) byte {
	var p byte
	for i := 0; i < 8; i++ {
		mask := -byte(b & 1)
		p ^= a & mask
		hiMask := -byte(a >> 7)
		a = (a << 1) ^ (0x1B & hiMask)
		b >>= 1
	}
	return p
}

// gfInv computes the multiplicative inverse a^(-1) = a^254 in GF(2^8)* via a fixed addition chain
// (100% constant-time; caller must guarantee a != 0).
func gfInv(a byte) byte {
	a2 := gfMul(a, a)
	a3 := gfMul(a2, a)
	a6 := gfMul(a3, a3)
	a12 := gfMul(a6, a6)
	a15 := gfMul(a12, a3)
	a30 := gfMul(a15, a15)
	a60 := gfMul(a30, a30)
	a120 := gfMul(a60, a60)
	a126 := gfMul(a120, a6)
	a127 := gfMul(a126, a)
	return gfMul(a127, a127) // a^254
}

func shamirIntegrityTag(secret []byte) [shamirIntegrityTagLen]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("peerpolis:shamir:tag:v1:"))
	_, _ = h.Write(secret)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var tag [shamirIntegrityTagLen]byte
	copy(tag[:], sum[:shamirIntegrityTagLen])
	return tag
}

// SplitSecret splits secret into total M-of-N Shamir shares over GF(256) (2 <= threshold <= total <= 255).
// Embeds a 128-bit cryptographic integrity tag inside the split payload so any tampered or corrupted
// share is detected immediately on reconstruction while preserving information-theoretic secrecy for < M shares.
func SplitSecret(secret []byte, threshold, total int) ([]RawShare, error) {
	if len(secret) == 0 {
		return nil, errors.New("shamir split: secret must not be empty")
	}
	if threshold < shamirMinThreshold {
		return nil, fmt.Errorf("shamir split: threshold %d must be >= %d", threshold, shamirMinThreshold)
	}
	if total < threshold || total > shamirMaxShares {
		return nil, fmt.Errorf("shamir split: invalid total shares %d for threshold %d", total, threshold)
	}

	tag := shamirIntegrityTag(secret)
	payload := make([]byte, len(secret)+shamirIntegrityTagLen)
	copy(payload, secret)
	copy(payload[len(secret):], tag[:])
	defer zeroBytes(payload)

	shares := make([]RawShare, total)
	for i := 0; i < total; i++ {
		shares[i] = RawShare{
			Index: byte(i + 1),
			Data:  make([]byte, len(payload)),
		}
	}

	// Random polynomial coefficients a_1..a_{M-1} per payload byte.
	coeffBuf := make([]byte, len(payload)*(threshold-1))
	if _, err := rand.Read(coeffBuf); err != nil {
		return nil, fmt.Errorf("shamir split: read randomness: %w", err)
	}
	defer zeroBytes(coeffBuf)

	for byteIdx, secretByte := range payload {
		coeffs := coeffBuf[byteIdx*(threshold-1) : (byteIdx+1)*(threshold-1)]
		for sIdx := 0; sIdx < total; sIdx++ {
			x := shares[sIdx].Index
			// Evaluate f(x) = secretByte + c_0*x + ... + c_{M-2}*x^{M-1} via Horner's method.
			var acc byte
			for d := threshold - 2; d >= 0; d-- {
				acc = gfMul(acc, x) ^ coeffs[d]
			}
			acc = gfMul(acc, x) ^ secretByte
			shares[sIdx].Data[byteIdx] = acc
		}
	}
	return shares, nil
}

// CombineShares reconstructs the secret from at least threshold GF(256) Shamir shares via
// Lagrange interpolation at x = 0 and verifies the embedded 128-bit cryptographic integrity tag.
func CombineShares(shares []RawShare, threshold int) ([]byte, error) {
	if threshold < shamirMinThreshold {
		return nil, fmt.Errorf("shamir combine: threshold %d must be >= %d", threshold, shamirMinThreshold)
	}
	if len(shares) < threshold {
		return nil, fmt.Errorf("shamir combine: insufficient shares (got %d, need at least %d)", len(shares), threshold)
	}

	// Validate all provided shares for non-zero distinct indices and uniform length.
	seen := make(map[byte]struct{}, len(shares))
	payloadLen := len(shares[0].Data)
	if payloadLen <= shamirIntegrityTagLen {
		return nil, fmt.Errorf("shamir combine: share data length %d too short", payloadLen)
	}
	for i, s := range shares {
		if s.Index == 0 {
			return nil, fmt.Errorf("shamir combine: share %d has invalid index 0", i)
		}
		if _, dup := seen[s.Index]; dup {
			return nil, fmt.Errorf("shamir combine: duplicate share index %d", s.Index)
		}
		seen[s.Index] = struct{}{}
		if len(s.Data) != payloadLen {
			return nil, fmt.Errorf("shamir combine: share %d length mismatch (%d != %d)", i, len(s.Data), payloadLen)
		}
	}

	// Use the first `threshold` shares to compute Lagrange basis coefficients L_i(0) in GF(256).
	used := shares[:threshold]
	basis := make([]byte, threshold)
	for i := 0; i < threshold; i++ {
		var num byte = 1
		var den byte = 1
		xi := used[i].Index
		for j := 0; j < threshold; j++ {
			if i == j {
				continue
			}
			xj := used[j].Index
			num = gfMul(num, xj)    // 0 ^ xj = xj
			den = gfMul(den, xi^xj) // xi - xj = xi ^ xj in GF(2^8)
		}
		basis[i] = gfMul(num, gfInv(den))
	}

	payload := make([]byte, payloadLen)
	defer zeroBytes(payload)
	for byteIdx := 0; byteIdx < payloadLen; byteIdx++ {
		var val byte
		for i := 0; i < threshold; i++ {
			val ^= gfMul(used[i].Data[byteIdx], basis[i])
		}
		payload[byteIdx] = val
	}

	secretLen := payloadLen - shamirIntegrityTagLen
	secret := make([]byte, secretLen)
	copy(secret, payload[:secretLen])
	gotTag := payload[secretLen:]
	wantTag := shamirIntegrityTag(secret)
	if subtle.ConstantTimeCompare(gotTag, wantTag[:]) != 1 {
		zeroBytes(secret)
		return nil, ErrShareIntegrityFailed
	}
	return secret, nil
}

// ==========================================
// 3. AUTHENTICATED TIER 1 SOCIAL RECOVERY ENVELOPES & PROTOCOL
// ==========================================

func deriveShareAEADKey(shared, ephemPub, recipientPub []byte, domain string) [32]byte {
	r := hkdf.New(sha256.New, shared, append(append([]byte(nil), ephemPub...), recipientPub...), []byte(domain))
	var key [32]byte
	_, _ = io.ReadFull(r, key[:])
	return key
}

func socialShareAAD(recoveryID, ownerUserID, custodianUserID string, index, threshold, total, version uint32) []byte {
	var b bytes.Buffer
	b.WriteString("peerpolis:social-share:v1:")
	b.WriteString(recoveryID)
	b.WriteByte('|')
	b.WriteString(ownerUserID)
	b.WriteByte('|')
	b.WriteString(custodianUserID)
	var nums [16]byte
	binary.BigEndian.PutUint32(nums[0:4], version)
	binary.BigEndian.PutUint32(nums[4:8], index)
	binary.BigEndian.PutUint32(nums[8:12], threshold)
	binary.BigEndian.PutUint32(nums[12:16], total)
	b.Write(nums[:])
	return b.Bytes()
}

// SealSocialRecoveryShare encrypts rawShare to custodianPubKey (via ephemeral X25519 + XChaCha20-Poly1305)
// and signs the resulting SocialRecoveryShare envelope with ownerID's root Ed25519 key.
func SealSocialRecoveryShare(
	ownerID *ppcrypto.Identity,
	recoveryID string,
	custodianUserID string,
	custodianPubKey ed25519.PublicKey,
	rawShare RawShare,
	threshold uint32,
	totalShares uint32,
	authCommitment []byte,
	now time.Time,
) (*pbv1.SocialRecoveryShare, error) {
	if ownerID == nil || !ownerID.HasRootKey() {
		return nil, errors.New("seal social share: owner root identity is required")
	}
	if len(custodianPubKey) != ed25519.PublicKeySize {
		return nil, errors.New("seal social share: invalid custodian public key length")
	}
	if recoveryID == "" || custodianUserID == "" || rawShare.Index == 0 {
		return nil, errors.New("seal social share: missing metadata")
	}

	custodianX25519, err := ppcrypto.Ed25519PublicToX25519(custodianPubKey)
	if err != nil {
		return nil, fmt.Errorf("seal social share: convert custodian pubkey: %w", err)
	}
	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("seal social share: generate ephemeral x25519: %w", err)
	}
	shared, err := ephemPriv.ECDH(custodianX25519)
	if err != nil {
		return nil, fmt.Errorf("seal social share: ecdh: %w", err)
	}
	defer zeroBytes(shared)

	ephemPubBytes := ephemPriv.PublicKey().Bytes()
	aeadKey := deriveShareAEADKey(shared, ephemPubBytes, custodianX25519.Bytes(), "peerpolis:social-share-key:v1")
	defer zeroBytes(aeadKey[:])

	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		return nil, fmt.Errorf("seal social share: init cipher: %w", err)
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("seal social share: nonce: %w", err)
	}

	aad := socialShareAAD(recoveryID, ownerID.UserID(), custodianUserID, uint32(rawShare.Index), threshold, totalShares, socialShareVersion)
	ciphertext := aead.Seal(nil, nonce, rawShare.Data, aad)

	env := &pbv1.SocialRecoveryShare{
		Version:            socialShareVersion,
		RecoveryId:         recoveryID,
		OwnerUserId:        ownerID.UserID(),
		OwnerPubKey:        ownerID.UserPublicKey(),
		CustodianUserId:    custodianUserID,
		CustodianPubKey:    append([]byte(nil), custodianPubKey...),
		ShareIndex:         uint32(rawShare.Index),
		Threshold:          threshold,
		TotalShares:        totalShares,
		EphemeralX25519Pub: ephemPubBytes,
		Nonce:              nonce,
		EncryptedShare:     ciphertext,
		CreatedAt:          now.UTC().Unix(),
		AuthCommitment:     append([]byte(nil), authCommitment...),
	}
	canonical, err := canonicalSocialShareBytes(env)
	if err != nil {
		return nil, fmt.Errorf("seal social share: %w", err)
	}
	sig, err := ownerID.SignAsUser(canonical)
	if err != nil {
		return nil, fmt.Errorf("seal social share: sign: %w", err)
	}
	env.OwnerSignature = sig
	return env, nil
}

func canonicalSocialShareBytes(s *pbv1.SocialRecoveryShare) ([]byte, error) {
	cloned, ok := proto.Clone(s).(*pbv1.SocialRecoveryShare)
	if !ok {
		return nil, errors.New("canonical social share: unexpected clone type")
	}
	cloned.OwnerSignature = nil
	return ppcrypto.MarshalDeterministic(cloned)
}

// VerifySocialRecoveryShare validates the structure, UserID derivations, and root Ed25519 signature of share.
func VerifySocialRecoveryShare(share *pbv1.SocialRecoveryShare) error {
	if share == nil {
		return errors.New("verify social share: nil share")
	}
	if share.Version != socialShareVersion {
		return fmt.Errorf("verify social share: unsupported version %d", share.Version)
	}
	if share.RecoveryId == "" || share.OwnerUserId == "" || share.CustodianUserId == "" {
		return errors.New("verify social share: missing identifiers")
	}
	if share.ShareIndex == 0 || share.ShareIndex > shamirMaxShares {
		return fmt.Errorf("verify social share: invalid share_index %d", share.ShareIndex)
	}
	if share.Threshold < shamirMinThreshold || share.TotalShares < share.Threshold || share.TotalShares > shamirMaxShares {
		return fmt.Errorf("verify social share: invalid threshold %d/%d", share.Threshold, share.TotalShares)
	}
	if len(share.OwnerPubKey) != ed25519.PublicKeySize || len(share.CustodianPubKey) != ed25519.PublicKeySize {
		return errors.New("verify social share: invalid public key length")
	}
	ownerID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(share.OwnerPubKey))
	if err != nil || ownerID != share.OwnerUserId {
		return errors.New("verify social share: owner_user_id does not match owner_pub_key")
	}
	custID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(share.CustodianPubKey))
	if err != nil || custID != share.CustodianUserId {
		return errors.New("verify social share: custodian_user_id does not match custodian_pub_key")
	}
	if len(share.EphemeralX25519Pub) != 32 || len(share.Nonce) != chacha20poly1305.NonceSizeX || len(share.EncryptedShare) == 0 {
		return errors.New("verify social share: malformed ciphertext fields")
	}
	if len(share.OwnerSignature) != ed25519.SignatureSize {
		return errors.New("verify social share: invalid owner_signature length")
	}
	canonical, err := canonicalSocialShareBytes(share)
	if err != nil {
		return fmt.Errorf("verify social share: %w", err)
	}
	if !ed25519.Verify(ed25519.PublicKey(share.OwnerPubKey), canonical, share.OwnerSignature) {
		return errors.New("verify social share: invalid owner signature")
	}
	return nil
}

// UnsealSocialRecoveryShare decrypts a verified SocialRecoveryShare using custodianPriv.
func UnsealSocialRecoveryShare(custodianPriv ed25519.PrivateKey, share *pbv1.SocialRecoveryShare) (RawShare, error) {
	if err := VerifySocialRecoveryShare(share); err != nil {
		return RawShare{}, err
	}
	if len(custodianPriv) != ed25519.PrivateKeySize {
		return RawShare{}, errors.New("unseal social share: invalid custodian private key")
	}
	custPub := custodianPriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(custPub, share.CustodianPubKey) {
		return RawShare{}, errors.New("unseal social share: custodian key does not match envelope")
	}

	custX25519, err := ppcrypto.Ed25519PrivateToX25519(custodianPriv)
	if err != nil {
		return RawShare{}, fmt.Errorf("unseal social share: derive x25519 key: %w", err)
	}
	ephemPub, err := ecdh.X25519().NewPublicKey(share.EphemeralX25519Pub)
	if err != nil {
		return RawShare{}, fmt.Errorf("unseal social share: parse ephemeral pubkey: %w", err)
	}
	shared, err := custX25519.ECDH(ephemPub)
	if err != nil {
		return RawShare{}, fmt.Errorf("unseal social share: ecdh: %w", err)
	}
	defer zeroBytes(shared)

	aeadKey := deriveShareAEADKey(shared, share.EphemeralX25519Pub, custX25519.PublicKey().Bytes(), "peerpolis:social-share-key:v1")
	defer zeroBytes(aeadKey[:])

	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		return RawShare{}, fmt.Errorf("unseal social share: init cipher: %w", err)
	}
	aad := socialShareAAD(share.RecoveryId, share.OwnerUserId, share.CustodianUserId, share.ShareIndex, share.Threshold, share.TotalShares, share.Version)
	plain, err := aead.Open(nil, share.Nonce, share.EncryptedShare, aad)
	if err != nil {
		return RawShare{}, fmt.Errorf("unseal social share: authentication failed: %w", err)
	}
	return RawShare{
		Index: byte(share.ShareIndex),
		Data:  plain,
	}, nil
}

// PortableRecoveryShare is an offline JSON-encoded share representation for `--shares file1,file2`.
type PortableRecoveryShare struct {
	Version     uint32 `json:"version"`
	RecoveryID  string `json:"recovery_id"`
	OwnerUserID string `json:"owner_user_id"`
	ShareIndex  byte   `json:"share_index"`
	Threshold   uint32 `json:"threshold"`
	TotalShares uint32 `json:"total_shares"`
	DataB64     string `json:"data"`
}

func canonicalFetchRespBytes(resp *pbv1.SocialRecoveryFetchResponse) ([]byte, error) {
	cloned, ok := proto.Clone(resp).(*pbv1.SocialRecoveryFetchResponse)
	if !ok {
		return nil, errors.New("canonical fetch response: unexpected clone type")
	}
	cloned.CustodianSignature = nil
	return ppcrypto.MarshalDeterministic(cloned)
}

// RecoveryPeerResolver resolves connected libp2p PeerIDs for Tier 1 custodians.
type RecoveryPeerResolver interface {
	UserPeerIDs(userID string) []string
	RefreshLocalIdentity(ctx context.Context) error
}

// RecoveryService handles BIP-39 mnemonic export/restore and Tier 1 custodian Shamir social recovery.
type RecoveryService struct {
	host       host.Host
	identity   *ppcrypto.Identity
	repo       *storage.Repository
	paths      config.Paths
	passphrase []byte
	resolver   RecoveryPeerResolver
	clock      func() time.Time
	logger     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

// NewRecoveryService registers /peerpolis/recovery/1.0.0 on host and initializes recovery operations.
func NewRecoveryService(
	h host.Host,
	id *ppcrypto.Identity,
	repo *storage.Repository,
	paths config.Paths,
	passphrase []byte,
	resolver RecoveryPeerResolver,
	clock func() time.Time,
	logger *slog.Logger,
) *RecoveryService {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	rs := &RecoveryService{
		host:       h,
		identity:   id,
		repo:       repo,
		paths:      paths,
		passphrase: append([]byte(nil), passphrase...),
		resolver:   resolver,
		clock:      clock,
		logger:     logger,
		ctx:        ctx,
		cancel:     cancel,
	}
	if h != nil {
		h.SetStreamHandler(RecoveryProtocolID, rs.handleRecoveryStream)
	}
	return rs
}

// Close unregisters /peerpolis/recovery/1.0.0, cancels in-flight handlers, and zeroes stored passphrase copy.
func (rs *RecoveryService) Close() error {
	rs.mu.Lock()
	if rs.closed {
		rs.mu.Unlock()
		return nil
	}
	rs.closed = true
	rs.mu.Unlock()

	if rs.host != nil {
		rs.host.RemoveStreamHandler(RecoveryProtocolID)
	}
	rs.cancel()
	rs.wg.Wait()
	zeroBytes(rs.passphrase)
	return nil
}

// ExportMnemonic encodes the local root Ed25519 seed as a 24-word English BIP-39 mnemonic.
// Never logs the mnemonic or seed.
func (rs *RecoveryService) ExportMnemonic() (string, string, error) {
	seed, err := rs.identity.UserSeed()
	if err != nil {
		return "", "", fmt.Errorf("export mnemonic: %w", err)
	}
	defer zeroBytes(seed)

	mnemonic, err := EntropyToMnemonic(seed)
	if err != nil {
		return "", "", fmt.Errorf("export mnemonic: %w", err)
	}
	return rs.identity.UserID(), mnemonic, nil
}

// RecoverFromMnemonic validates mnemonic, derives the deterministic Ed25519 root keypair,
// mints a fresh DeviceCertificate for this node's NodeKey, persists user.key.enc + device.cert.pb,
// adopts the recovered root identity live, and refreshes Tier 0 Self-Group state.
func (rs *RecoveryService) RecoverFromMnemonic(ctx context.Context, mnemonic, deviceName string) (string, string, *pbv1.DeviceCertificate, error) {
	rootPriv, err := DeriveRootKeyFromMnemonic(mnemonic)
	if err != nil {
		return "", "", nil, fmt.Errorf("recover from mnemonic: %w", err)
	}
	defer zeroBytes(rootPriv)

	return rs.installRecoveredRootKey(ctx, rootPriv, deviceName)
}

func (rs *RecoveryService) installRecoveredRootKey(
	ctx context.Context,
	rootPriv ed25519.PrivateKey,
	deviceName string,
) (string, string, *pbv1.DeviceCertificate, error) {
	label := strings.TrimSpace(deviceName)
	if label == "" {
		label = rs.identity.DeviceCertificate().GetDeviceName()
	}
	if label == "" {
		label = "recovered-device"
	}

	now := rs.clock().UTC()
	cert, err := ppcrypto.NewDeviceCertificate(rootPriv, rs.identity.NodePublicKey(), label, now.Unix(), 0)
	if err != nil {
		return "", "", nil, fmt.Errorf("recover identity: mint device cert: %w", err)
	}
	if err := rs.identity.AdoptRecoveredRoot(rootPriv, cert); err != nil {
		return "", "", nil, fmt.Errorf("recover identity: adopt root key: %w", err)
	}

	if rs.paths.UserKeyPath != "" && len(rs.passphrase) > 0 {
		if err := ppcrypto.SaveIdentityFiles(rs.paths.UserKeyPath, rs.paths.NodeKeyPath, rs.paths.DeviceCertPath, rs.identity, rs.passphrase); err != nil {
			return "", "", nil, fmt.Errorf("recover identity: persist identity files: %w", err)
		}
		if rs.paths.DeviceKeyPath != "" {
			_ = os.Remove(rs.paths.DeviceKeyPath)
		}
	}

	certBytes, err := ppcrypto.MarshalDeterministic(cert)
	if err == nil && rs.repo != nil {
		_ = rs.repo.UpsertDevice(ctx, storage.DeviceRecord{
			DeviceID:     rs.identity.DeviceID(),
			UserID:       rs.identity.UserID(),
			DeviceName:   cert.DeviceName,
			NodePubKey:   rs.identity.NodePublicKey(),
			DevicePubKey: rs.identity.DevicePublicKey(),
			Status:       storage.DeviceStatusActive,
			IssuedAt:     cert.IssuedAt,
			ExpiresAt:    cert.ExpiresAt,
			CertBytes:    certBytes,
		})
	}

	if rs.resolver != nil {
		if err := rs.resolver.RefreshLocalIdentity(ctx); err != nil {
			rs.logger.Warn("refresh control plane after identity recovery returned error", "err", err)
		}
	}

	rs.logger.Info("recovered root identity", "user_id", rs.identity.UserID(), "device_id", rs.identity.DeviceID())
	return rs.identity.UserID(), rs.identity.DeviceID(), cert, nil
}

// CreateSocialRecoveryShares splits the local root identity seed using M-of-N Shamir's Secret Sharing,
// wraps each share in an authenticated SocialRecoveryShare encrypted to a trusted Tier 1 (DYADIC)
// custodian peer, and delivers shares over /peerpolis/recovery/1.0.0 to reachable custodians.
func (rs *RecoveryService) CreateSocialRecoveryShares(
	ctx context.Context,
	threshold uint32,
	custodianUserIDs []string,
	custodianAddrs []string,
	recoveryPassphrase string,
) (string, []*pbv1.SocialRecoveryShare, []string, error) {
	if !rs.identity.HasRootKey() {
		return "", nil, nil, errors.New("create social shares: root user key is required")
	}
	// Deduplicate custodians preserving order.
	seen := make(map[string]struct{}, len(custodianUserIDs))
	uniqueCustodians := make([]string, 0, len(custodianUserIDs))
	for _, rawUID := range custodianUserIDs {
		uid := strings.TrimSpace(rawUID)
		if uid == "" {
			continue
		}
		if uid == rs.identity.UserID() {
			return "", nil, nil, errors.New("create social shares: cannot select self as custodian")
		}
		if _, dup := seen[uid]; dup {
			return "", nil, nil, fmt.Errorf("create social shares: duplicate custodian user_id %s", uid)
		}
		seen[uid] = struct{}{}
		uniqueCustodians = append(uniqueCustodians, uid)
	}
	total := uint32(len(uniqueCustodians))
	if threshold < shamirMinThreshold || total < threshold || total > shamirMaxShares {
		return "", nil, nil, fmt.Errorf("create social shares: invalid threshold %d for %d custodians", threshold, total)
	}

	// Verify every selected custodian is a trusted Tier 1 (GROUP_TIER_DYADIC) peer with a known pubkey.
	custodianPubs := make([]ed25519.PublicKey, 0, len(uniqueCustodians))
	for _, uid := range uniqueCustodians {
		ok, err := rs.repo.IsDyadicPeer(ctx, rs.identity.UserID(), uid)
		if err != nil {
			return "", nil, nil, fmt.Errorf("create social shares: check tier 1 peer %s: %w", uid, err)
		}
		if !ok {
			return "", nil, nil, fmt.Errorf("create social shares: peer %s is not a Tier 1 (GROUP_TIER_DYADIC) peer", uid)
		}
		peerRec, err := rs.repo.GetPeer(ctx, uid)
		if err != nil || len(peerRec.UserPubKey) != ed25519.PublicKeySize {
			return "", nil, nil, fmt.Errorf("create social shares: missing public key for custodian %s", uid)
		}
		custodianPubs = append(custodianPubs, ed25519.PublicKey(peerRec.UserPubKey))
	}

	// Optional dial of explicit custodian multiaddrs so delivery reaches peers immediately.
	if rs.host != nil {
		for _, addrStr := range custodianAddrs {
			trimmed := strings.TrimSpace(addrStr)
			if trimmed == "" {
				continue
			}
			if ai, err := parseMultiaddrInfo(trimmed); err == nil && ai.ID != rs.host.ID() {
				dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = rs.host.Connect(dialCtx, *ai)
				cancel()
			}
		}
	}

	rootSeed, err := rs.identity.UserSeed()
	if err != nil {
		return "", nil, nil, fmt.Errorf("create social shares: %w", err)
	}
	defer zeroBytes(rootSeed)

	rawShares, err := SplitSecret(rootSeed, int(threshold), int(total))
	if err != nil {
		return "", nil, nil, fmt.Errorf("create social shares: %w", err)
	}
	defer func() {
		for i := range rawShares {
			zeroBytes(rawShares[i].Data)
		}
	}()

	var recIDBytes [16]byte
	if _, err := rand.Read(recIDBytes[:]); err != nil {
		return "", nil, nil, fmt.Errorf("create social shares: generate recovery_id: %w", err)
	}
	recoveryID := hex.EncodeToString(recIDBytes[:])

	var authCommit []byte
	if recoveryPassphrase != "" {
		sum := sha256.Sum256([]byte(recoveryPassphrase))
		authCommit = sum[:]
	}

	now := rs.clock().UTC()
	envelopes := make([]*pbv1.SocialRecoveryShare, 0, len(uniqueCustodians))
	var delivered []string

	for i, uid := range uniqueCustodians {
		env, err := SealSocialRecoveryShare(
			rs.identity,
			recoveryID,
			uid,
			custodianPubs[i],
			rawShares[i],
			threshold,
			total,
			authCommit,
			now,
		)
		if err != nil {
			return "", nil, nil, err
		}
		envelopes = append(envelopes, env)

		if rs.deliverShareToCustodian(ctx, uid, custodianAddrs, env) {
			delivered = append(delivered, uid)
		}
	}

	rs.logger.Info("created social recovery shares",
		"recovery_id", recoveryID,
		"threshold", threshold,
		"total_shares", total,
		"delivered", len(delivered),
	)
	return recoveryID, envelopes, delivered, nil
}

func (rs *RecoveryService) deliverShareToCustodian(
	ctx context.Context,
	custodianUserID string,
	hintAddrs []string,
	env *pbv1.SocialRecoveryShare,
) bool {
	if rs.host == nil {
		return false
	}
	var candidatePeers []peer.ID
	seen := make(map[peer.ID]struct{})
	if rs.resolver != nil {
		for _, pidStr := range rs.resolver.UserPeerIDs(custodianUserID) {
			if pid, err := peer.Decode(pidStr); err == nil && pid != rs.host.ID() {
				if _, ok := seen[pid]; !ok {
					seen[pid] = struct{}{}
					candidatePeers = append(candidatePeers, pid)
				}
			}
		}
	}
	for _, addrStr := range hintAddrs {
		if ai, err := parseMultiaddrInfo(strings.TrimSpace(addrStr)); err == nil && ai.ID != rs.host.ID() {
			if _, ok := seen[ai.ID]; !ok {
				seen[ai.ID] = struct{}{}
				candidatePeers = append(candidatePeers, ai.ID)
			}
		}
	}

	for _, pid := range candidatePeers {
		streamCtx, cancel := context.WithTimeout(ctx, recoveryStreamTimeout)
		s, err := rs.host.NewStream(streamCtx, pid, RecoveryProtocolID)
		if err != nil {
			cancel()
			continue
		}
		_ = s.SetDeadline(time.Now().Add(recoveryStreamTimeout))
		werr := writeTypedProtoFrame(s, recoveryFramePutReq, env)
		if werr != nil {
			_ = s.Reset()
			cancel()
			continue
		}
		var resp pbv1.SocialRecoveryFetchResponse
		rerr := readTypedProtoFrame(bufio.NewReader(s), recoveryFramePutResp, &resp)
		_ = s.Close()
		cancel()
		if rerr == nil && resp.GetAccepted() {
			return true
		}
	}
	return false
}

// RecoverFromSocialShares collects M-of-N shares (from direct share payloads and/or live Tier 1 custodians
// over /peerpolis/recovery/1.0.0), reconstructs and integrity-checks the 32-byte root seed, verifies
// the reconstructed UserID against expectedOwnerUserID (when provided), and installs the recovered root identity.
func (rs *RecoveryService) RecoverFromSocialShares(
	ctx context.Context,
	expectedOwnerUserID string,
	recoveryID string,
	custodianAddrs []string,
	sharePayloads [][]byte,
	recoveryPassphrase string,
	deviceName string,
) (string, string, *pbv1.DeviceCertificate, uint32, error) {
	ownerUID := strings.TrimSpace(expectedOwnerUserID)
	recID := strings.TrimSpace(recoveryID)

	var (
		collected   []RawShare
		threshold   uint32
		totalShares uint32
		seenIdx     = make(map[byte]struct{})
	)
	defer func() {
		for i := range collected {
			zeroBytes(collected[i].Data)
		}
	}()

	addCandidate := func(candOwner, candRecID string, idx byte, candThreshold, candTotal uint32, data []byte) error {
		if idx == 0 || len(data) <= shamirIntegrityTagLen {
			return errors.New("invalid share payload")
		}
		if candThreshold < shamirMinThreshold || candTotal < candThreshold {
			return errors.New("invalid share threshold metadata")
		}
		if ownerUID == "" {
			ownerUID = candOwner
		} else if candOwner != "" && candOwner != ownerUID {
			return fmt.Errorf("share owner_user_id mismatch")
		}
		if recID == "" {
			recID = candRecID
		} else if candRecID != "" && candRecID != recID {
			return fmt.Errorf("share recovery_id mismatch")
		}
		if threshold == 0 {
			threshold = candThreshold
			totalShares = candTotal
		} else if candThreshold != threshold || candTotal != totalShares {
			return fmt.Errorf("share threshold/total mismatch")
		}
		if _, dup := seenIdx[idx]; dup {
			return nil
		}
		seenIdx[idx] = struct{}{}
		collected = append(collected, RawShare{
			Index: idx,
			Data:  append([]byte(nil), data...),
		})
		return nil
	}

	// 1. Parse any direct offline/file share payloads first.
	for i, raw := range sharePayloads {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			continue
		}
		var portable PortableRecoveryShare
		if err := json.Unmarshal(trimmed, &portable); err == nil && portable.DataB64 != "" {
			shareData, derr := base64.RawURLEncoding.DecodeString(portable.DataB64)
			if derr != nil {
				shareData, derr = base64.StdEncoding.DecodeString(portable.DataB64)
			}
			if derr != nil {
				return "", "", nil, 0, fmt.Errorf("recover social shares: decode share[%d]: %w", i, derr)
			}
			if err := addCandidate(portable.OwnerUserID, portable.RecoveryID, portable.ShareIndex, portable.Threshold, portable.TotalShares, shareData); err != nil {
				zeroBytes(shareData)
				return "", "", nil, 0, fmt.Errorf("recover social shares: share[%d]: %w", i, err)
			}
			zeroBytes(shareData)
			continue
		}
		return "", "", nil, 0, fmt.Errorf("recover social shares: unsupported share payload format at index %d", i)
	}

	// 2. Fetch shares from live Tier 1 custodians over /peerpolis/recovery/1.0.0.
	if len(custodianAddrs) > 0 && rs.host != nil {
		if ownerUID == "" {
			return "", "", nil, 0, errors.New("recover social shares: owner_user_id is required when fetching from custodian peers")
		}
		for _, addrStr := range custodianAddrs {
			trimmed := strings.TrimSpace(addrStr)
			if trimmed == "" {
				continue
			}
			share, meta, ferr := rs.fetchShareFromCustodian(ctx, trimmed, ownerUID, recID, recoveryPassphrase)
			if ferr != nil {
				rs.logger.Debug("fetch social recovery share from custodian failed", "addr", trimmed, "err", ferr)
				continue
			}
			if err := addCandidate(meta.OwnerUserId, meta.RecoveryId, share.Index, meta.Threshold, meta.TotalShares, share.Data); err != nil {
				zeroBytes(share.Data)
				return "", "", nil, 0, fmt.Errorf("recover social shares: %w", err)
			}
			zeroBytes(share.Data)
			if threshold > 0 && uint32(len(collected)) >= threshold {
				break
			}
		}
	}

	if threshold == 0 || uint32(len(collected)) < threshold {
		return "", "", nil, 0, fmt.Errorf("recover social shares: insufficient valid shares collected (got %d, need threshold %d)", len(collected), threshold)
	}

	reconstructedSeed, err := CombineShares(collected, int(threshold))
	if err != nil {
		return "", "", nil, 0, fmt.Errorf("recover social shares: %w", err)
	}
	defer zeroBytes(reconstructedSeed)

	if len(reconstructedSeed) != ed25519.SeedSize {
		return "", "", nil, 0, fmt.Errorf("recover social shares: unexpected reconstructed seed length %d", len(reconstructedSeed))
	}
	rootPriv := ed25519.NewKeyFromSeed(reconstructedSeed)
	defer zeroBytes(rootPriv)

	derivedUserID, err := ppcrypto.DeriveUserID(rootPriv.Public().(ed25519.PublicKey))
	if err != nil {
		return "", "", nil, 0, fmt.Errorf("recover social shares: derive user_id: %w", err)
	}
	if ownerUID != "" && derivedUserID != ownerUID {
		return "", "", nil, 0, fmt.Errorf("recover social shares: reconstructed user_id mismatch")
	}

	uid, devID, cert, err := rs.installRecoveredRootKey(ctx, rootPriv, deviceName)
	if err != nil {
		return "", "", nil, 0, err
	}
	return uid, devID, cert, threshold, nil
}

func (rs *RecoveryService) fetchShareFromCustodian(
	ctx context.Context,
	addrStr string,
	ownerUserID string,
	recoveryID string,
	recoveryPassphrase string,
) (RawShare, *pbv1.SocialRecoveryFetchResponse, error) {
	ai, err := parseMultiaddrInfo(addrStr)
	if err != nil {
		return RawShare{}, nil, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, recoveryStreamTimeout)
	defer cancel()

	if err := rs.host.Connect(reqCtx, *ai); err != nil {
		return RawShare{}, nil, fmt.Errorf("connect custodian: %w", err)
	}

	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return RawShare{}, nil, fmt.Errorf("generate ephemeral x25519: %w", err)
	}
	ephemPubBytes := ephemPriv.PublicKey().Bytes()

	s, err := rs.host.NewStream(reqCtx, ai.ID, RecoveryProtocolID)
	if err != nil {
		return RawShare{}, nil, fmt.Errorf("open recovery stream: %w", err)
	}
	defer func() { _ = s.Close() }()
	_ = s.SetDeadline(time.Now().Add(recoveryStreamTimeout))

	req := &pbv1.SocialRecoveryFetchRequest{
		OwnerUserId:                 ownerUserID,
		RecoveryId:                  recoveryID,
		RequesterEphemeralX25519Pub: ephemPubBytes,
	}
	if recoveryPassphrase != "" {
		req.AuthProof = []byte(recoveryPassphrase)
	}
	if err := writeTypedProtoFrame(s, recoveryFrameFetchReq, req); err != nil {
		return RawShare{}, nil, err
	}

	var resp pbv1.SocialRecoveryFetchResponse
	if err := readTypedProtoFrame(bufio.NewReader(s), recoveryFrameFetchResp, &resp); err != nil {
		return RawShare{}, nil, err
	}
	if !resp.GetAccepted() {
		return RawShare{}, nil, fmt.Errorf("custodian rejected fetch: %s", resp.GetError())
	}
	if len(resp.CustodianPubKey) != ed25519.PublicKeySize || len(resp.CustodianSignature) != ed25519.SignatureSize {
		return RawShare{}, nil, errors.New("custodian response missing valid signature")
	}
	canonical, err := canonicalFetchRespBytes(&resp)
	if err != nil {
		return RawShare{}, nil, err
	}
	if !ed25519.Verify(ed25519.PublicKey(resp.CustodianPubKey), canonical, resp.CustodianSignature) {
		return RawShare{}, nil, errors.New("custodian response signature invalid")
	}
	custEphemPub, err := ecdh.X25519().NewPublicKey(resp.EphemeralX25519Pub)
	if err != nil {
		return RawShare{}, nil, fmt.Errorf("parse custodian ephemeral pubkey: %w", err)
	}
	shared, err := ephemPriv.ECDH(custEphemPub)
	if err != nil {
		return RawShare{}, nil, fmt.Errorf("ecdh: %w", err)
	}
	defer zeroBytes(shared)

	aeadKey := deriveShareAEADKey(shared, resp.EphemeralX25519Pub, ephemPubBytes, "peerpolis:social-fetch-key:v1")
	defer zeroBytes(aeadKey[:])

	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		return RawShare{}, nil, err
	}
	aad := socialShareAAD(resp.RecoveryId, resp.OwnerUserId, resp.CustodianUserId, resp.ShareIndex, resp.Threshold, resp.TotalShares, resp.Version)
	plain, err := aead.Open(nil, resp.Nonce, resp.ReencryptedShare, aad)
	if err != nil {
		return RawShare{}, nil, fmt.Errorf("decrypt custodian response: %w", err)
	}
	return RawShare{
		Index: byte(resp.ShareIndex),
		Data:  plain,
	}, &resp, nil
}

func (rs *RecoveryService) handleRecoveryStream(s network.Stream) {
	rs.mu.Lock()
	if rs.closed {
		rs.mu.Unlock()
		_ = s.Reset()
		return
	}
	rs.wg.Add(1)
	rs.mu.Unlock()
	defer rs.wg.Done()
	defer func() { _ = s.Close() }()

	ctx, cancel := context.WithTimeout(rs.ctx, recoveryStreamTimeout)
	defer cancel()
	_ = s.SetDeadline(time.Now().Add(recoveryStreamTimeout))

	r := bufio.NewReader(s)
	frameType, body, err := readRawTypedFrame(r, maxRecoveryFrameBytes)
	if err != nil {
		_ = s.Reset()
		return
	}

	switch frameType {
	case recoveryFramePutReq:
		rs.handlePutShare(ctx, s, body)
	case recoveryFrameFetchReq:
		rs.handleFetchShare(ctx, s, body)
	default:
		_ = s.Reset()
	}
}

func (rs *RecoveryService) handlePutShare(ctx context.Context, s network.Stream, body []byte) {
	var share pbv1.SocialRecoveryShare
	if err := proto.Unmarshal(body, &share); err != nil {
		_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: "malformed share"})
		return
	}
	if err := VerifySocialRecoveryShare(&share); err != nil {
		_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: "invalid share signature"})
		return
	}
	if share.CustodianUserId != rs.identity.UserID() || !bytes.Equal(share.CustodianPubKey, rs.identity.UserPublicKey()) {
		_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: "custodian mismatch"})
		return
	}
	isDyadic, err := rs.repo.IsDyadicPeer(ctx, rs.identity.UserID(), share.OwnerUserId)
	if err != nil || !isDyadic {
		_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: "sender is not a Tier 1 dyadic peer"})
		return
	}
	if err := rs.repo.UpsertSocialRecoveryShare(ctx, &share); err != nil {
		_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: "storage error"})
		return
	}
	_ = writeTypedProtoFrame(s, recoveryFramePutResp, &pbv1.SocialRecoveryFetchResponse{
		Accepted:        true,
		RecoveryId:      share.RecoveryId,
		OwnerUserId:     share.OwnerUserId,
		CustodianUserId: share.CustodianUserId,
		ShareIndex:      share.ShareIndex,
		Threshold:       share.Threshold,
		TotalShares:     share.TotalShares,
		Version:         share.Version,
	})
}

func (rs *RecoveryService) handleFetchShare(ctx context.Context, s network.Stream, body []byte) {
	reject := func(msg string) {
		_ = writeTypedProtoFrame(s, recoveryFrameFetchResp, &pbv1.SocialRecoveryFetchResponse{Accepted: false, Error: msg})
	}
	var req pbv1.SocialRecoveryFetchRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		reject("malformed fetch request")
		return
	}
	if req.OwnerUserId == "" || len(req.RequesterEphemeralX25519Pub) != 32 {
		reject("missing owner_user_id or requester ephemeral key")
		return
	}
	reqPub, err := ecdh.X25519().NewPublicKey(req.RequesterEphemeralX25519Pub)
	if err != nil {
		reject("invalid requester ephemeral key")
		return
	}
	share, err := rs.repo.GetSocialRecoveryShare(ctx, req.OwnerUserId, rs.identity.UserID(), req.RecoveryId)
	if err != nil {
		reject("share not found")
		return
	}
	if len(share.AuthCommitment) > 0 {
		sum := sha256.Sum256(req.AuthProof)
		if subtle.ConstantTimeCompare(sum[:], share.AuthCommitment) != 1 {
			reject("invalid recovery passphrase")
			return
		}
	}

	custPriv, err := rs.identity.UserPrivateKey()
	if err != nil {
		reject("custodian lacks root decryption key")
		return
	}
	defer zeroBytes(custPriv)

	rawShare, err := UnsealSocialRecoveryShare(custPriv, share)
	if err != nil {
		reject("failed to unseal stored share")
		return
	}
	defer zeroBytes(rawShare.Data)

	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		reject("ephemeral key generation failed")
		return
	}
	shared, err := ephemPriv.ECDH(reqPub)
	if err != nil {
		reject("ecdh failed")
		return
	}
	defer zeroBytes(shared)

	ephemPubBytes := ephemPriv.PublicKey().Bytes()
	aeadKey := deriveShareAEADKey(shared, ephemPubBytes, req.RequesterEphemeralX25519Pub, "peerpolis:social-fetch-key:v1")
	defer zeroBytes(aeadKey[:])

	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		reject("cipher init failed")
		return
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		reject("nonce generation failed")
		return
	}
	aad := socialShareAAD(share.RecoveryId, share.OwnerUserId, share.CustodianUserId, share.ShareIndex, share.Threshold, share.TotalShares, share.Version)
	reenc := aead.Seal(nil, nonce, rawShare.Data, aad)

	resp := &pbv1.SocialRecoveryFetchResponse{
		Accepted:           true,
		Version:            share.Version,
		RecoveryId:         share.RecoveryId,
		OwnerUserId:        share.OwnerUserId,
		CustodianUserId:    share.CustodianUserId,
		ShareIndex:         share.ShareIndex,
		Threshold:          share.Threshold,
		TotalShares:        share.TotalShares,
		EphemeralX25519Pub: ephemPubBytes,
		Nonce:              nonce,
		ReencryptedShare:   reenc,
		CustodianPubKey:    rs.identity.UserPublicKey(),
	}
	canonical, err := canonicalFetchRespBytes(resp)
	if err != nil {
		reject("marshal response failed")
		return
	}
	sig, err := rs.identity.SignAsUser(canonical)
	if err != nil {
		reject("sign response failed")
		return
	}
	resp.CustodianSignature = sig
	_ = writeTypedProtoFrame(s, recoveryFrameFetchResp, resp)
}

func parseMultiaddrInfo(addrStr string) (*peer.AddrInfo, error) {
	maddr, err := ma.NewMultiaddr(addrStr)
	if err != nil {
		return nil, fmt.Errorf("parse multiaddr %q: %w", addrStr, err)
	}
	ai, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return nil, fmt.Errorf("extract peer addr info %q: %w", addrStr, err)
	}
	return ai, nil
}

func writeTypedProtoFrame(w io.Writer, frameType byte, msg proto.Message) error {
	body, err := ppcrypto.MarshalDeterministic(msg)
	if err != nil {
		return fmt.Errorf("marshal frame: %w", err)
	}
	if len(body) > maxRecoveryFrameBytes {
		return fmt.Errorf("frame too large: %d bytes", len(body))
	}
	var hdr [1 + binary.MaxVarintLen64]byte
	hdr[0] = frameType
	n := binary.PutUvarint(hdr[1:], uint64(len(body)))
	if _, err := w.Write(hdr[:1+n]); err != nil {
		return fmt.Errorf("write frame header: %w", err)
	}
	if _, err := w.Write(body); err != nil {
		return fmt.Errorf("write frame body: %w", err)
	}
	return nil
}

func readRawTypedFrame(r *bufio.Reader, maxLen int) (byte, []byte, error) {
	frameType, err := r.ReadByte()
	if err != nil {
		return 0, nil, fmt.Errorf("read frame type: %w", err)
	}
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return 0, nil, fmt.Errorf("read frame length: %w", err)
	}
	if length == 0 || length > uint64(maxLen) {
		return 0, nil, fmt.Errorf("invalid frame length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, nil, fmt.Errorf("read frame body: %w", err)
	}
	return frameType, buf, nil
}

func readTypedProtoFrame(r *bufio.Reader, expectedType byte, out proto.Message) error {
	frameType, body, err := readRawTypedFrame(r, maxRecoveryFrameBytes)
	if err != nil {
		return err
	}
	if frameType != expectedType {
		return fmt.Errorf("unexpected frame type 0x%02x (want 0x%02x)", frameType, expectedType)
	}
	if err := proto.Unmarshal(body, out); err != nil {
		return fmt.Errorf("unmarshal frame: %w", err)
	}
	return nil
}

func zeroBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
