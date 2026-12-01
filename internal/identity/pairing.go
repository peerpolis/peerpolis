package identity

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/hmac"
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
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
	"google.golang.org/protobuf/proto"
)

const (
	// PairingProtocolID is the ephemeral libp2p stream protocol for QR/SAS device pairing.
	PairingProtocolID protocol.ID = "/peerpolis/pairing/1.0.0"

	pairingProtocolVersion uint32 = 1
	defaultPairingTTL             = 5 * time.Minute
	minPairingTTL                 = 5 * time.Second
	maxPairingTTL                 = 30 * time.Minute
	pairingAckTimeout             = 10 * time.Second

	pairingFrameHello   byte = 0x01
	pairingFrameConfirm byte = 0x02
	pairingFrameBundle  byte = 0x03
)

var (
	// ErrPairingSessionNotFound indicates an unknown pairing session_id.
	ErrPairingSessionNotFound = errors.New("pairing: session not found")
	// ErrPairingSessionExpired indicates the pairing session TTL elapsed.
	ErrPairingSessionExpired = errors.New("pairing: session expired")
	// ErrSASMismatch indicates the supplied SAS confirmation code did not match the derived SAS.
	ErrSASMismatch = errors.New("pairing: SAS mismatch")
)

// PairingURI is the compact JSON payload encoded inside peerpolis://pair?v=1&d=<base64url>.
type PairingURI struct {
	SessionID string   `json:"s"`
	TokenB64  string   `json:"t"`
	HostAddrs []string `json:"a"`
	ExpiresAt int64    `json:"e"`
}

// EncodePairingURI builds a compact QR-ready pairing URI (`peerpolis://pair?v=1&d=...`).
func EncodePairingURI(sessionID string, token []byte, hostAddrs []string, expiresAt int64) (string, error) {
	if sessionID == "" || len(token) == 0 || len(hostAddrs) == 0 {
		return "", errors.New("encode pairing uri: session_id, token, and host_addrs are required")
	}
	payload := PairingURI{
		SessionID: sessionID,
		TokenB64:  base64.RawURLEncoding.EncodeToString(token),
		HostAddrs: append([]string(nil), hostAddrs...),
		ExpiresAt: expiresAt,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode pairing uri: %w", err)
	}
	encoded := base64.RawURLEncoding.EncodeToString(raw)
	return "peerpolis://pair?v=1&d=" + encoded, nil
}

// ParsePairingURI decodes and validates a peerpolis://pair URI (or raw base64url JSON token).
func ParsePairingURI(rawURI string) (*PairingURI, []byte, error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return nil, nil, errors.New("parse pairing uri: empty URI")
	}
	encoded := trimmed
	if strings.HasPrefix(trimmed, "peerpolis://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return nil, nil, fmt.Errorf("parse pairing uri: %w", err)
		}
		if u.Host != "pair" {
			return nil, nil, fmt.Errorf("parse pairing uri: unsupported host %q", u.Host)
		}
		if v := u.Query().Get("v"); v != "" && v != "1" {
			return nil, nil, fmt.Errorf("parse pairing uri: unsupported version %q", v)
		}
		encoded = u.Query().Get("d")
	}
	jsonBytes, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, nil, fmt.Errorf("parse pairing uri: base64 decode: %w", err)
	}
	var p PairingURI
	if err := json.Unmarshal(jsonBytes, &p); err != nil {
		return nil, nil, fmt.Errorf("parse pairing uri: json decode: %w", err)
	}
	if p.SessionID == "" || p.TokenB64 == "" || len(p.HostAddrs) == 0 || p.ExpiresAt <= 0 {
		return nil, nil, errors.New("parse pairing uri: missing required fields")
	}
	token, err := base64.RawURLEncoding.DecodeString(p.TokenB64)
	if err != nil || len(token) < 16 {
		return nil, nil, errors.New("parse pairing uri: invalid session token")
	}
	return &p, token, nil
}

// PairingTranscriptInputs holds all handshake parameters bound into the SAS and AEAD key derivation.
type PairingTranscriptInputs struct {
	SessionID          string
	HostPeerID         string
	JoinerPeerID       string
	HostEphemeralPub   []byte // 32 bytes X25519
	JoinerEphemeralPub []byte // 32 bytes X25519
	HostUserPubKey     []byte // 32 bytes Ed25519
	JoinerNodePubKey   []byte // 32 bytes Ed25519
}

// PairingMaterial holds the HKDF-SHA256 derived SAS values and ephemeral session keys.
type PairingMaterial struct {
	TranscriptHash [sha256.Size]byte
	SASNumeric     string // 6-digit numeric SAS formatted "NNN-NNN"
	SASWords       string // 4-word deterministic BIP-39 SAS
	AEADKey        [chacha20poly1305.KeySize]byte
	ConfirmMACKey  [sha256.Size]byte
}

// Zero clears all sensitive derived key bytes in place.
func (m *PairingMaterial) Zero() {
	if m == nil {
		return
	}
	zeroBytes(m.TranscriptHash[:])
	zeroBytes(m.AEADKey[:])
	zeroBytes(m.ConfirmMACKey[:])
}

func computePairingTranscriptHash(in PairingTranscriptInputs) ([sha256.Size]byte, error) {
	if in.SessionID == "" || in.HostPeerID == "" || in.JoinerPeerID == "" {
		return [sha256.Size]byte{}, errors.New("pairing transcript: missing session or peer IDs")
	}
	if len(in.HostEphemeralPub) != 32 || len(in.JoinerEphemeralPub) != 32 {
		return [sha256.Size]byte{}, errors.New("pairing transcript: invalid ephemeral x25519 pubkey length")
	}
	if len(in.HostUserPubKey) != ed25519.PublicKeySize || len(in.JoinerNodePubKey) != ed25519.PublicKeySize {
		return [sha256.Size]byte{}, errors.New("pairing transcript: invalid ed25519 pubkey length")
	}

	h := sha256.New()
	writeLP := func(b []byte) {
		var lb [4]byte
		binary.BigEndian.PutUint32(lb[:], uint32(len(b)))
		_, _ = h.Write(lb[:])
		_, _ = h.Write(b)
	}
	_, _ = h.Write([]byte("peerpolis:pairing:transcript:v1"))
	writeLP([]byte(in.SessionID))
	writeLP([]byte(in.HostPeerID))
	writeLP([]byte(in.JoinerPeerID))
	writeLP(in.HostEphemeralPub)
	writeLP(in.JoinerEphemeralPub)
	writeLP(in.HostUserPubKey)
	writeLP(in.JoinerNodePubKey)

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum, nil
}

// DerivePairingMaterial derives the Short Authentication String (6-digit numeric + 4-word BIP-39)
// and XChaCha20-Poly1305 AEAD encryption key via HKDF-SHA256 bound to sharedSecret and the full
// handshake transcript so any MITM substituting keys alters the SAS and breaks decryption.
func DerivePairingMaterial(in PairingTranscriptInputs, sharedSecret []byte) (*PairingMaterial, error) {
	if len(sharedSecret) != 32 {
		return nil, fmt.Errorf("derive pairing material: invalid shared secret length %d", len(sharedSecret))
	}
	transcriptHash, err := computePairingTranscriptHash(in)
	if err != nil {
		return nil, err
	}

	prk := hkdf.Extract(sha256.New, sharedSecret, transcriptHash[:])
	defer zeroBytes(prk)

	// 1. Derive 12 bytes of SAS material: 4 bytes for 6-digit numeric + 8 bytes for 4 BIP-39 words (44 bits).
	var sasBytes [12]byte
	if _, err := io.ReadFull(hkdf.Expand(sha256.New, prk, []byte("peerpolis:pairing:sas:v1")), sasBytes[:]); err != nil {
		return nil, fmt.Errorf("derive pairing material: sas hkdf: %w", err)
	}
	codeNum := binary.BigEndian.Uint32(sasBytes[0:4]) % 1_000_000
	sasNumeric := fmt.Sprintf("%03d-%03d", codeNum/1000, codeNum%1000)

	wordBits := binary.BigEndian.Uint64(sasBytes[4:12])
	words := [4]string{
		bip39EnglishWordlist[(wordBits>>53)&0x7FF],
		bip39EnglishWordlist[(wordBits>>42)&0x7FF],
		bip39EnglishWordlist[(wordBits>>31)&0x7FF],
		bip39EnglishWordlist[(wordBits>>20)&0x7FF],
	}
	sasWords := strings.Join(words[:], " ")

	// 2. Derive 32-byte XChaCha20-Poly1305 bundle encryption key.
	mat := &PairingMaterial{
		TranscriptHash: transcriptHash,
		SASNumeric:     sasNumeric,
		SASWords:       sasWords,
	}
	if _, err := io.ReadFull(hkdf.Expand(sha256.New, prk, []byte("peerpolis:pairing:aead:v1")), mat.AEADKey[:]); err != nil {
		mat.Zero()
		return nil, fmt.Errorf("derive pairing material: aead hkdf: %w", err)
	}
	// 3. Derive 32-byte confirmation MAC key.
	if _, err := io.ReadFull(hkdf.Expand(sha256.New, prk, []byte("peerpolis:pairing:confirm:v1")), mat.ConfirmMACKey[:]); err != nil {
		mat.Zero()
		return nil, fmt.Errorf("derive pairing material: confirm hkdf: %w", err)
	}
	return mat, nil
}

func pairingConfirmMAC(macKey [sha256.Size]byte, sessionID, role string) []byte {
	m := hmac.New(sha256.New, macKey[:])
	_, _ = m.Write([]byte("peerpolis:pairing:confirm-mac:v1:"))
	_, _ = m.Write([]byte(sessionID))
	_, _ = m.Write([]byte(":"))
	_, _ = m.Write([]byte(role))
	return m.Sum(nil)
}

func pairingBundleAAD(transcriptHash [sha256.Size]byte) []byte {
	const prefix = "peerpolis:pairing:bundle:v1:"
	aad := make([]byte, 0, len(prefix)+len(transcriptHash))
	aad = append(aad, prefix...)
	aad = append(aad, transcriptHash[:]...)
	return aad
}

// SealPairingBundle encrypts payload using XChaCha20-Poly1305 under the transcript-bound pairing AEAD key.
func SealPairingBundle(sessionID string, aeadKey [chacha20poly1305.KeySize]byte, transcriptHash [sha256.Size]byte, payload *pbv1.PairingBundlePayload) (*pbv1.PairingBundle, error) {
	if sessionID == "" || payload == nil {
		return nil, errors.New("seal pairing bundle: invalid arguments")
	}
	plain, err := ppcrypto.MarshalDeterministic(payload)
	if err != nil {
		return nil, fmt.Errorf("seal pairing bundle: marshal: %w", err)
	}
	defer zeroBytes(plain)

	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		return nil, fmt.Errorf("seal pairing bundle: init cipher: %w", err)
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("seal pairing bundle: nonce: %w", err)
	}
	ct := aead.Seal(nil, nonce, plain, pairingBundleAAD(transcriptHash))
	return &pbv1.PairingBundle{
		SessionId:  sessionID,
		Nonce:      nonce,
		Ciphertext: ct,
	}, nil
}

// OpenPairingBundle decrypts and authenticates a PairingBundle under the transcript-bound pairing AEAD key.
func OpenPairingBundle(aeadKey [chacha20poly1305.KeySize]byte, transcriptHash [sha256.Size]byte, bundle *pbv1.PairingBundle) (*pbv1.PairingBundlePayload, error) {
	if bundle == nil || len(bundle.Nonce) != chacha20poly1305.NonceSizeX || len(bundle.Ciphertext) == 0 {
		return nil, errors.New("open pairing bundle: malformed bundle")
	}
	aead, err := chacha20poly1305.NewX(aeadKey[:])
	if err != nil {
		return nil, fmt.Errorf("open pairing bundle: init cipher: %w", err)
	}
	plain, err := aead.Open(nil, bundle.Nonce, bundle.Ciphertext, pairingBundleAAD(transcriptHash))
	if err != nil {
		return nil, fmt.Errorf("open pairing bundle: authentication failed: %w", err)
	}
	defer zeroBytes(plain)

	var payload pbv1.PairingBundlePayload
	if err := proto.Unmarshal(plain, &payload); err != nil {
		return nil, fmt.Errorf("open pairing bundle: unmarshal payload: %w", err)
	}
	return &payload, nil
}

func normalizeSASInput(s string) string {
	cleaned := strings.ToLower(strings.TrimSpace(s))
	cleaned = strings.ReplaceAll(cleaned, "-", "")
	return strings.Join(strings.Fields(cleaned), " ")
}

func sasMatches(expected, sasNumeric, sasWords string) bool {
	norm := normalizeSASInput(expected)
	if norm == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(norm), []byte(normalizeSASInput(sasNumeric))) == 1 ||
		subtle.ConstantTimeCompare([]byte(norm), []byte(normalizeSASInput(sasWords))) == 1
}

// PairingHostHooks notifies the Control Plane when a joining device adopts a paired identity.
type PairingHostHooks interface {
	FullAddrs() []string
	OnDevicePaired(ctx context.Context, selfGroupID string, selfGroupSecret []byte, hostAddrs []string) error
}

type pairingDecision struct {
	accept bool
	reason string
}

type pairingSession struct {
	mu              sync.Mutex
	sessionID       string
	role            string // "host" | "joiner"
	state           pbv1.PairingSessionState
	pairingURI      string
	qrASCII         string
	localDeviceName string
	peerDeviceName  string
	peerDeviceID    string
	peerNodePub     ed25519.PublicKey
	hostUserPub     ed25519.PublicKey
	sasNumeric      string
	sasWords        string
	expiresAt       time.Time
	errMsg          string
	issuedCert      *pbv1.DeviceCertificate

	// Sensitive ephemeral state (always zeroed on terminal transition).
	token     []byte
	ephemPriv *ecdh.PrivateKey
	material  *PairingMaterial

	stream     network.Stream
	ctx        context.Context
	cancel     context.CancelFunc
	decisionCh chan pairingDecision
	doneCh     chan struct{}
	doneOnce   sync.Once
}

func (s *pairingSession) markDone() {
	s.doneOnce.Do(func() {
		close(s.doneCh)
	})
}

func (s *pairingSession) zeroSecretsLocked() {
	zeroBytes(s.token)
	s.token = nil
	s.ephemPriv = nil
	if s.material != nil {
		s.material.Zero()
		s.material = nil
	}
}

func (s *pairingSession) snapshot(now time.Time) *pbv1.PairingSessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	if (s.state == pbv1.PairingSessionState_PAIRING_STATE_WAITING_FOR_PEER ||
		s.state == pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM) &&
		now.After(s.expiresAt) {
		s.state = pbv1.PairingSessionState_PAIRING_STATE_EXPIRED
		s.errMsg = "pairing session expired"
		s.zeroSecretsLocked()
	}
	var certCopy *pbv1.DeviceCertificate
	if s.issuedCert != nil {
		certCopy = proto.Clone(s.issuedCert).(*pbv1.DeviceCertificate)
	}
	return &pbv1.PairingSessionInfo{
		SessionId:         s.sessionID,
		Role:              s.role,
		State:             s.state,
		PairingUri:        s.pairingURI,
		QrAscii:           s.qrASCII,
		SasNumeric:        s.sasNumeric,
		SasWords:          s.sasWords,
		LocalDeviceName:   s.localDeviceName,
		PeerDeviceName:    s.peerDeviceName,
		PeerDeviceId:      s.peerDeviceID,
		ExpiresAt:         s.expiresAt.UTC().Unix(),
		Error:             s.errMsg,
		IssuedCertificate: certCopy,
	}
}

// PairingService manages ephemeral /peerpolis/pairing/1.0.0 sessions on a PeerPolis node.
type PairingService struct {
	host       host.Host
	identity   *ppcrypto.Identity
	repo       *storage.Repository
	paths      config.Paths
	passphrase []byte
	hooks      PairingHostHooks
	clock      func() time.Time
	logger     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	sessions map[string]*pairingSession
	closed   bool
}

// NewPairingService registers /peerpolis/pairing/1.0.0 on host and initializes pairing session state.
func NewPairingService(
	h host.Host,
	id *ppcrypto.Identity,
	repo *storage.Repository,
	paths config.Paths,
	passphrase []byte,
	hooks PairingHostHooks,
	clock func() time.Time,
	logger *slog.Logger,
) *PairingService {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	ps := &PairingService{
		host:       h,
		identity:   id,
		repo:       repo,
		paths:      paths,
		passphrase: append([]byte(nil), passphrase...),
		hooks:      hooks,
		clock:      clock,
		logger:     logger,
		ctx:        ctx,
		cancel:     cancel,
		sessions:   make(map[string]*pairingSession),
	}
	if h != nil {
		h.SetStreamHandler(PairingProtocolID, ps.handlePairingStream)
	}
	return ps
}

// Close removes the /peerpolis/pairing/1.0.0 handler, aborts active sessions, zeroes all ephemeral keys,
// and waits for all background goroutines to exit cleanly.
func (ps *PairingService) Close() error {
	ps.mu.Lock()
	if ps.closed {
		ps.mu.Unlock()
		return nil
	}
	ps.closed = true
	sessions := make([]*pairingSession, 0, len(ps.sessions))
	for _, sess := range ps.sessions {
		sessions = append(sessions, sess)
	}
	ps.mu.Unlock()

	if ps.host != nil {
		ps.host.RemoveStreamHandler(PairingProtocolID)
	}
	ps.cancel()
	for _, sess := range sessions {
		sess.cancel()
		sess.mu.Lock()
		if sess.stream != nil {
			_ = sess.stream.Reset()
		}
		sess.zeroSecretsLocked()
		sess.mu.Unlock()
	}
	ps.wg.Wait()
	zeroBytes(ps.passphrase)
	return nil
}

// CreatePairingSession creates a new host-side pairing session with ephemeral X25519 keys,
// QR-ready pairing URI, optional ASCII QR rendering, and bounded TTL.
func (ps *PairingService) CreatePairingSession(ctx context.Context, ttl time.Duration, deviceName string) (*pbv1.PairingSessionInfo, error) {
	if !ps.identity.HasRootKey() {
		return nil, errors.New("create pairing session: root user key is required to authorize new devices")
	}
	if ttl <= 0 {
		ttl = defaultPairingTTL
	}
	if ttl < minPairingTTL {
		ttl = minPairingTTL
	}
	if ttl > maxPairingTTL {
		ttl = maxPairingTTL
	}

	var hostAddrs []string
	if ps.hooks != nil {
		hostAddrs = ps.hooks.FullAddrs()
	}
	if len(hostAddrs) == 0 && ps.host != nil {
		suffix := "/p2p/" + ps.host.ID().String()
		for _, a := range ps.host.Addrs() {
			hostAddrs = append(hostAddrs, a.String()+suffix)
		}
	}
	if len(hostAddrs) == 0 {
		return nil, errors.New("create pairing session: node has no active libp2p listen addresses")
	}
	// Prefer a single compact address for QR scannability (keeping up to 2 addresses).
	if len(hostAddrs) > 2 {
		hostAddrs = hostAddrs[:2]
	}

	var sidBytes [16]byte
	if _, err := rand.Read(sidBytes[:]); err != nil {
		return nil, fmt.Errorf("create pairing session: generate session_id: %w", err)
	}
	sessionID := hex.EncodeToString(sidBytes[:])

	token := make([]byte, 16)
	if _, err := rand.Read(token); err != nil {
		return nil, fmt.Errorf("create pairing session: generate token: %w", err)
	}

	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		zeroBytes(token)
		return nil, fmt.Errorf("create pairing session: generate ephemeral x25519: %w", err)
	}

	now := ps.clock().UTC()
	expiresAt := now.Add(ttl)

	uri, err := EncodePairingURI(sessionID, token, hostAddrs, expiresAt.Unix())
	if err != nil {
		zeroBytes(token)
		return nil, err
	}
	qrASCII, _ := RenderASCIIQR(uri)

	label := strings.TrimSpace(deviceName)
	if label == "" {
		label = ps.identity.DeviceCertificate().GetDeviceName()
	}
	if label == "" {
		label = "host-device"
	}

	sessCtx, sessCancel := context.WithDeadline(ps.ctx, expiresAt)
	sess := &pairingSession{
		sessionID:       sessionID,
		role:            "host",
		state:           pbv1.PairingSessionState_PAIRING_STATE_WAITING_FOR_PEER,
		pairingURI:      uri,
		qrASCII:         qrASCII,
		localDeviceName: label,
		expiresAt:       expiresAt,
		token:           token,
		ephemPriv:       ephemPriv,
		ctx:             sessCtx,
		cancel:          sessCancel,
		decisionCh:      make(chan pairingDecision, 1),
		doneCh:          make(chan struct{}),
	}

	ps.mu.Lock()
	if ps.closed {
		ps.mu.Unlock()
		sessCancel()
		zeroBytes(token)
		return nil, errors.New("create pairing session: pairing service closed")
	}
	ps.sessions[sessionID] = sess
	ps.mu.Unlock()

	ps.logger.Info("created device pairing session", "session_id", sessionID, "expires_at", expiresAt.Unix())
	return sess.snapshot(now), nil
}

// GetPairingSession returns the current snapshot of sessionID.
func (ps *PairingService) GetPairingSession(sessionID string) (*pbv1.PairingSessionInfo, error) {
	trimmed := strings.TrimSpace(sessionID)
	ps.mu.Lock()
	sess, ok := ps.sessions[trimmed]
	ps.mu.Unlock()
	if !ok {
		return nil, ErrPairingSessionNotFound
	}
	return sess.snapshot(ps.clock().UTC()), nil
}

// JoinPairingSession dials the host encoded in pairingURI over /peerpolis/pairing/1.0.0, performs the
// ephemeral X25519 ECDH handshake, computes the transcript-bound SAS, and awaits host SAS confirmation.
func (ps *PairingService) JoinPairingSession(ctx context.Context, pairingURI, deviceName string) (*pbv1.PairingSessionInfo, error) {
	if ps.host == nil {
		return nil, errors.New("join pairing session: libp2p host is not initialized")
	}
	parsed, token, err := ParsePairingURI(pairingURI)
	if err != nil {
		return nil, err
	}
	defer zeroBytes(token)

	now := ps.clock().UTC()
	expiresAt := time.Unix(parsed.ExpiresAt, 0).UTC()
	if !expiresAt.After(now) {
		return nil, ErrPairingSessionExpired
	}

	label := strings.TrimSpace(deviceName)
	if label == "" {
		label = ps.identity.DeviceCertificate().GetDeviceName()
	}
	if label == "" {
		label = "paired-device"
	}

	// Dial one of the host multiaddrs encoded in the pairing URI.
	var (
		hostPeerID peer.ID
		connected  bool
		lastErr    error
	)
	for _, addrStr := range parsed.HostAddrs {
		ai, perr := parseMultiaddrInfo(addrStr)
		if perr != nil {
			lastErr = perr
			continue
		}
		if ai.ID == ps.host.ID() {
			return nil, errors.New("join pairing session: cannot pair device with itself")
		}
		dialCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		cerr := ps.host.Connect(dialCtx, *ai)
		cancel()
		if cerr != nil {
			lastErr = cerr
			continue
		}
		hostPeerID = ai.ID
		connected = true
		break
	}
	if !connected {
		return nil, fmt.Errorf("join pairing session: connect host: %w", lastErr)
	}

	ephemPriv, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("join pairing session: generate ephemeral x25519: %w", err)
	}

	s, err := ps.host.NewStream(ctx, hostPeerID, PairingProtocolID)
	if err != nil {
		return nil, fmt.Errorf("join pairing session: open pairing stream: %w", err)
	}
	_ = s.SetDeadline(expiresAt)

	joinerNodePub := ps.identity.NodePublicKey()
	reqHello := &pbv1.PairingHello{
		Version:            pairingProtocolVersion,
		SessionId:          parsed.SessionID,
		SessionToken:       token,
		EphemeralX25519Pub: ephemPriv.PublicKey().Bytes(),
		NodePubKey:         joinerNodePub,
		DeviceName:         label,
		IsHostResponse:     false,
	}
	if err := writeTypedProtoFrame(s, pairingFrameHello, reqHello); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("join pairing session: send hello: %w", err)
	}

	reader := bufio.NewReader(s)
	var respHello pbv1.PairingHello
	if err := readTypedProtoFrame(reader, pairingFrameHello, &respHello); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("join pairing session: read host hello: %w", err)
	}
	if !respHello.IsHostResponse || respHello.SessionId != parsed.SessionID || respHello.Version != pairingProtocolVersion {
		_ = s.Reset()
		return nil, errors.New("join pairing session: invalid host hello")
	}
	if err := verifyNodePubMatchesPeer(respHello.NodePubKey, hostPeerID); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("join pairing session: host peer identity mismatch: %w", err)
	}
	if len(respHello.UserPubKey) != ed25519.PublicKeySize {
		_ = s.Reset()
		return nil, errors.New("join pairing session: invalid host user_pub_key")
	}
	hostEphemPub, err := ecdh.X25519().NewPublicKey(respHello.EphemeralX25519Pub)
	if err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("join pairing session: invalid host ephemeral x25519 pubkey: %w", err)
	}
	sharedSecret, err := ephemPriv.ECDH(hostEphemPub)
	if err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("join pairing session: ecdh: %w", err)
	}
	defer zeroBytes(sharedSecret)

	material, err := DerivePairingMaterial(PairingTranscriptInputs{
		SessionID:          parsed.SessionID,
		HostPeerID:         hostPeerID.String(),
		JoinerPeerID:       ps.host.ID().String(),
		HostEphemeralPub:   respHello.EphemeralX25519Pub,
		JoinerEphemeralPub: ephemPriv.PublicKey().Bytes(),
		HostUserPubKey:     respHello.UserPubKey,
		JoinerNodePubKey:   joinerNodePub,
	}, sharedSecret)
	if err != nil {
		_ = s.Reset()
		return nil, err
	}

	hostDeviceID, _ := ppcrypto.DeriveNodeID(ed25519.PublicKey(respHello.NodePubKey))
	sessCtx, sessCancel := context.WithDeadline(ps.ctx, expiresAt)
	sess := &pairingSession{
		sessionID:       parsed.SessionID,
		role:            "joiner",
		state:           pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM,
		pairingURI:      pairingURI,
		localDeviceName: label,
		peerDeviceName:  respHello.DeviceName,
		peerDeviceID:    hostDeviceID,
		peerNodePub:     append(ed25519.PublicKey(nil), respHello.NodePubKey...),
		hostUserPub:     append(ed25519.PublicKey(nil), respHello.UserPubKey...),
		sasNumeric:      material.SASNumeric,
		sasWords:        material.SASWords,
		expiresAt:       expiresAt,
		material:        material,
		stream:          s,
		ctx:             sessCtx,
		cancel:          sessCancel,
		decisionCh:      make(chan pairingDecision, 1),
		doneCh:          make(chan struct{}),
	}

	ps.mu.Lock()
	if ps.closed {
		ps.mu.Unlock()
		sessCancel()
		material.Zero()
		_ = s.Reset()
		return nil, errors.New("join pairing session: pairing service closed")
	}
	ps.sessions[parsed.SessionID] = sess
	ps.wg.Add(1)
	ps.mu.Unlock()

	go ps.runJoinerAwait(sess, s, reader)

	ps.logger.Info("joined pairing session; awaiting SAS confirmation",
		"session_id", parsed.SessionID,
		"host_device", respHello.DeviceName,
	)
	return sess.snapshot(ps.clock().UTC()), nil
}

// ConfirmPairingSAS confirms or rejects an active pairing session after visual SAS comparison.
// On the host device, accepting releases the encrypted DeviceKey + DeviceCertificate bundle;
// rejecting or supplying a mismatched expectedSAS immediately aborts and zeroes ephemeral state.
func (ps *PairingService) ConfirmPairingSAS(ctx context.Context, sessionID string, accept bool, expectedSAS string) (*pbv1.PairingSessionInfo, error) {
	trimmed := strings.TrimSpace(sessionID)
	ps.mu.Lock()
	sess, ok := ps.sessions[trimmed]
	ps.mu.Unlock()
	if !ok {
		return nil, ErrPairingSessionNotFound
	}

	now := ps.clock().UTC()
	sess.mu.Lock()
	if now.After(sess.expiresAt) && (sess.state == pbv1.PairingSessionState_PAIRING_STATE_WAITING_FOR_PEER ||
		sess.state == pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM) {
		sess.state = pbv1.PairingSessionState_PAIRING_STATE_EXPIRED
		sess.errMsg = "pairing session expired"
		sess.zeroSecretsLocked()
		sess.mu.Unlock()
		sess.cancel()
		return sess.snapshot(now), ErrPairingSessionExpired
	}
	if sess.state != pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM {
		st := sess.state
		sess.mu.Unlock()
		return sess.snapshot(now), fmt.Errorf("confirm pairing: session %s is in state %s (expected AWAITING_SAS_CONFIRM)", trimmed, st.String())
	}

	role := sess.role
	sasNum := sess.sasNumeric
	sasWords := sess.sasWords
	sess.mu.Unlock()

	var mismatchErr error
	dec := pairingDecision{accept: accept}
	if !accept {
		dec.reason = "sas_rejected"
	} else if strings.TrimSpace(expectedSAS) != "" && !sasMatches(expectedSAS, sasNum, sasWords) {
		dec.accept = false
		dec.reason = "sas_mismatch"
		mismatchErr = ErrSASMismatch
	}

	if role == "joiner" {
		if !dec.accept {
			sess.mu.Lock()
			st := sess.stream
			sess.mu.Unlock()
			if st != nil {
				_ = writeTypedProtoFrame(st, pairingFrameConfirm, &pbv1.PairingConfirm{
					SessionId: sess.sessionID,
					Accepted:  false,
					Reason:    dec.reason,
				})
				_ = st.Close()
			}
			sess.cancel()
		}
		select {
		case <-sess.doneCh:
		case <-ctx.Done():
			return sess.snapshot(ps.clock().UTC()), ctx.Err()
		}
		return sess.snapshot(ps.clock().UTC()), mismatchErr
	}

	// Host role: deliver decision to handlePairingStream and wait for completion/abort.
	select {
	case sess.decisionCh <- dec:
	default:
	}
	select {
	case <-sess.doneCh:
	case <-ctx.Done():
		return sess.snapshot(ps.clock().UTC()), ctx.Err()
	}

	info := sess.snapshot(ps.clock().UTC())
	if mismatchErr != nil {
		return info, mismatchErr
	}
	if info.State == pbv1.PairingSessionState_PAIRING_STATE_FAILED {
		return info, fmt.Errorf("confirm pairing: %s", info.Error)
	}
	return info, nil
}

func (ps *PairingService) handlePairingStream(s network.Stream) {
	ps.mu.Lock()
	if ps.closed {
		ps.mu.Unlock()
		_ = s.Reset()
		return
	}
	ps.wg.Add(1)
	ps.mu.Unlock()
	defer ps.wg.Done()
	defer func() { _ = s.Close() }()

	remotePeer := s.Conn().RemotePeer()
	_ = s.SetDeadline(time.Now().Add(30 * time.Second))
	reader := bufio.NewReader(s)

	var reqHello pbv1.PairingHello
	if err := readTypedProtoFrame(reader, pairingFrameHello, &reqHello); err != nil {
		_ = s.Reset()
		return
	}
	if reqHello.Version != pairingProtocolVersion || reqHello.IsHostResponse || reqHello.SessionId == "" {
		_ = s.Reset()
		return
	}

	ps.mu.Lock()
	sess, ok := ps.sessions[reqHello.SessionId]
	ps.mu.Unlock()
	if !ok {
		_ = s.Reset()
		return
	}

	// Validate session token, TTL, and state atomically.
	now := ps.clock().UTC()
	sess.mu.Lock()
	if sess.role != "host" || sess.state != pbv1.PairingSessionState_PAIRING_STATE_WAITING_FOR_PEER {
		sess.mu.Unlock()
		_ = s.Reset()
		return
	}
	if now.After(sess.expiresAt) {
		sess.state = pbv1.PairingSessionState_PAIRING_STATE_EXPIRED
		sess.errMsg = "pairing session expired"
		sess.zeroSecretsLocked()
		sess.mu.Unlock()
		sess.markDone()
		_ = s.Reset()
		return
	}
	if subtle.ConstantTimeCompare(reqHello.SessionToken, sess.token) != 1 {
		sess.mu.Unlock()
		_ = s.Reset()
		return
	}
	if err := verifyNodePubMatchesPeer(reqHello.NodePubKey, remotePeer); err != nil {
		sess.mu.Unlock()
		_ = s.Reset()
		return
	}
	joinerEphemPub, err := ecdh.X25519().NewPublicKey(reqHello.EphemeralX25519Pub)
	if err != nil {
		sess.mu.Unlock()
		_ = s.Reset()
		return
	}
	sharedSecret, err := sess.ephemPriv.ECDH(joinerEphemPub)
	if err != nil {
		sess.mu.Unlock()
		_ = s.Reset()
		return
	}
	hostEphemPubBytes := sess.ephemPriv.PublicKey().Bytes()
	hostUserPub := ps.identity.UserPublicKey()
	hostNodePub := ps.identity.NodePublicKey()
	localDevName := sess.localDeviceName
	expiresAt := sess.expiresAt
	sess.stream = s
	sess.mu.Unlock()
	defer zeroBytes(sharedSecret)

	// Send Host PairingHello response.
	_ = s.SetDeadline(expiresAt)
	respHello := &pbv1.PairingHello{
		Version:            pairingProtocolVersion,
		SessionId:          sess.sessionID,
		EphemeralX25519Pub: hostEphemPubBytes,
		NodePubKey:         hostNodePub,
		UserPubKey:         hostUserPub,
		DeviceName:         localDevName,
		ExpiresAt:          expiresAt.Unix(),
		IsHostResponse:     true,
	}
	if err := writeTypedProtoFrame(s, pairingFrameHello, respHello); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "failed sending host hello")
		return
	}

	material, err := DerivePairingMaterial(PairingTranscriptInputs{
		SessionID:          sess.sessionID,
		HostPeerID:         ps.host.ID().String(),
		JoinerPeerID:       remotePeer.String(),
		HostEphemeralPub:   hostEphemPubBytes,
		JoinerEphemeralPub: reqHello.EphemeralX25519Pub,
		HostUserPubKey:     hostUserPub,
		JoinerNodePubKey:   reqHello.NodePubKey,
	}, sharedSecret)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "failed deriving pairing keys")
		return
	}

	joinerDeviceID, err := ppcrypto.DeriveNodeID(ed25519.PublicKey(reqHello.NodePubKey))
	if err != nil {
		material.Zero()
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "invalid joiner device_id")
		return
	}
	joinerLabel := strings.TrimSpace(reqHello.DeviceName)
	if joinerLabel == "" {
		joinerLabel = "paired-device"
	}

	sess.mu.Lock()
	sess.peerDeviceName = joinerLabel
	sess.peerDeviceID = joinerDeviceID
	sess.peerNodePub = append(ed25519.PublicKey(nil), reqHello.NodePubKey...)
	sess.sasNumeric = material.SASNumeric
	sess.sasWords = material.SASWords
	sess.material = material
	sess.ephemPriv = nil // Ephemeral private key no longer needed after ECDH
	sess.state = pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM
	sess.mu.Unlock()

	// Single reader goroutine receives Joiner's early rejection OR final PairingConfirm ack.
	type confirmResult struct {
		msg *pbv1.PairingConfirm
		err error
	}
	joinerConfirmCh := make(chan confirmResult, 1)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		var c pbv1.PairingConfirm
		rerr := readTypedProtoFrame(reader, pairingFrameConfirm, &c)
		joinerConfirmCh <- confirmResult{msg: &c, err: rerr}
	}()
	defer func() {
		_ = s.Close()
		<-readerDone
	}()

	// Wait for Host ConfirmPairingSAS decision, Joiner early rejection, or TTL expiry.
	var decision pairingDecision
	select {
	case decision = <-sess.decisionCh:
	case res := <-joinerConfirmCh:
		reason := "peer aborted pairing"
		if res.err == nil && res.msg != nil && res.msg.Reason != "" {
			reason = res.msg.Reason
		}
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_REJECTED, reason)
		return
	case <-sess.ctx.Done():
		_ = writeTypedProtoFrame(s, pairingFrameConfirm, &pbv1.PairingConfirm{
			SessionId: sess.sessionID,
			Accepted:  false,
			Reason:    "session_expired",
		})
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_EXPIRED, "pairing session expired")
		return
	}

	if !decision.accept {
		_ = writeTypedProtoFrame(s, pairingFrameConfirm, &pbv1.PairingConfirm{
			SessionId: sess.sessionID,
			Accepted:  false,
			Reason:    decision.reason,
		})
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_REJECTED, decision.reason)
		return
	}

	// Host explicitly confirmed SAS: mint fresh delegated DeviceKey + signed DeviceCertificate.
	rootPriv, err := ps.identity.UserPrivateKey()
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "root key unavailable")
		return
	}
	defer zeroBytes(rootPriv)

	devicePub, devicePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "generate device key failed")
		return
	}
	defer zeroBytes(devicePriv)

	cert, err := ppcrypto.NewDelegatedDeviceCertificate(
		rootPriv,
		ed25519.PublicKey(reqHello.NodePubKey),
		devicePub,
		joinerLabel,
		ps.clock().UTC().Unix(),
		0,
	)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "sign device certificate failed")
		return
	}
	selfGroupID, err := ps.identity.SelfGroupID()
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "derive self group id failed")
		return
	}
	selfGroupSecret, err := ps.identity.DeriveSelfGroupSecret()
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "derive self group secret failed")
		return
	}
	defer zeroBytes(selfGroupSecret)

	var hostAddrs []string
	if ps.hooks != nil {
		hostAddrs = ps.hooks.FullAddrs()
	}

	bundlePayload := &pbv1.PairingBundlePayload{
		DeviceCertificate: cert,
		DeviceKeySeed:     append([]byte(nil), devicePriv.Seed()...),
		SelfGroupId:       selfGroupID,
		SelfGroupSecret:   append([]byte(nil), selfGroupSecret...),
		HostAddrs:         hostAddrs,
	}
	defer zeroBytes(bundlePayload.DeviceKeySeed)
	defer zeroBytes(bundlePayload.SelfGroupSecret)

	sess.mu.Lock()
	aeadKey := sess.material.AEADKey
	transcriptHash := sess.material.TranscriptHash
	macKey := sess.material.ConfirmMACKey
	sess.mu.Unlock()
	defer zeroBytes(aeadKey[:])
	defer zeroBytes(macKey[:])

	bundle, err := SealPairingBundle(sess.sessionID, aeadKey, transcriptHash, bundlePayload)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "encrypt pairing bundle failed")
		return
	}

	hostMAC := pairingConfirmMAC(macKey, sess.sessionID, "host")
	if err := writeTypedProtoFrame(s, pairingFrameConfirm, &pbv1.PairingConfirm{
		SessionId:  sess.sessionID,
		Accepted:   true,
		ConfirmMac: hostMAC,
	}); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "send pairing confirm failed")
		return
	}
	if err := writeTypedProtoFrame(s, pairingFrameBundle, bundle); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "send pairing bundle failed")
		return
	}

	// Wait for Joiner's final authenticated confirmation ack.
	ackTimer := time.NewTimer(pairingAckTimeout)
	defer ackTimer.Stop()
	select {
	case res := <-joinerConfirmCh:
		if res.err != nil || res.msg == nil || !res.msg.Accepted {
			ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_REJECTED, "joiner rejected or failed bundle verification")
			return
		}
		wantJoinerMAC := pairingConfirmMAC(macKey, sess.sessionID, "joiner")
		if subtle.ConstantTimeCompare(res.msg.ConfirmMac, wantJoinerMAC) != 1 {
			ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "joiner confirmation MAC mismatch")
			return
		}
	case <-ackTimer.C:
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "timed out waiting for joiner ack")
		return
	case <-sess.ctx.Done():
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_EXPIRED, "pairing session canceled")
		return
	}

	// Persist newly paired device in Host SQLite devices table.
	certBytes, err := ppcrypto.MarshalDeterministic(cert)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "marshal issued certificate failed")
		return
	}
	if err := ps.repo.UpsertDevice(ps.ctx, storage.DeviceRecord{
		DeviceID:     joinerDeviceID,
		UserID:       ps.identity.UserID(),
		DeviceName:   cert.DeviceName,
		NodePubKey:   append([]byte(nil), cert.NodePubKey...),
		DevicePubKey: append([]byte(nil), ppcrypto.EffectiveDevicePubKey(cert)...),
		Status:       storage.DeviceStatusActive,
		IssuedAt:     cert.IssuedAt,
		ExpiresAt:    cert.ExpiresAt,
		CertBytes:    certBytes,
	}); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "persist linked device failed")
		return
	}

	sess.mu.Lock()
	sess.issuedCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	sess.state = pbv1.PairingSessionState_PAIRING_STATE_COMPLETED
	sess.errMsg = ""
	sess.zeroSecretsLocked()
	sess.mu.Unlock()
	sess.markDone()

	ps.logger.Info("completed host device pairing", "session_id", sess.sessionID, "paired_device_id", joinerDeviceID, "device_name", cert.DeviceName)
}

func (ps *PairingService) failHostSession(sess *pairingSession, state pbv1.PairingSessionState, errMsg string) {
	sess.mu.Lock()
	sess.state = state
	sess.errMsg = errMsg
	sess.zeroSecretsLocked()
	sess.mu.Unlock()
	sess.markDone()
}

func (ps *PairingService) runJoinerAwait(sess *pairingSession, s network.Stream, reader *bufio.Reader) {
	defer ps.wg.Done()
	defer sess.markDone()
	defer sess.cancel()
	defer func() { _ = s.Close() }()

	// Interrupt blocked Read promptly if sess.ctx expires or Close() is called.
	stopWatch := context.AfterFunc(sess.ctx, func() {
		_ = s.SetDeadline(time.Now())
	})
	defer stopWatch()

	var hostConfirm pbv1.PairingConfirm
	if err := readTypedProtoFrame(reader, pairingFrameConfirm, &hostConfirm); err != nil {
		state := pbv1.PairingSessionState_PAIRING_STATE_FAILED
		msg := "host disconnected before confirmation"
		if sess.ctx.Err() != nil {
			state = pbv1.PairingSessionState_PAIRING_STATE_EXPIRED
			if errors.Is(sess.ctx.Err(), context.Canceled) {
				state = pbv1.PairingSessionState_PAIRING_STATE_REJECTED
				msg = "pairing aborted"
			} else {
				msg = "pairing session expired"
			}
		}
		ps.failHostSession(sess, state, msg)
		return
	}
	if !hostConfirm.Accepted {
		reason := hostConfirm.Reason
		if reason == "" {
			reason = "host rejected SAS"
		}
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_REJECTED, reason)
		return
	}

	sess.mu.Lock()
	if sess.material == nil {
		sess.mu.Unlock()
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "missing pairing material")
		return
	}
	aeadKey := sess.material.AEADKey
	transcriptHash := sess.material.TranscriptHash
	macKey := sess.material.ConfirmMACKey
	expectedUserPub := append(ed25519.PublicKey(nil), sess.hostUserPub...)
	sess.mu.Unlock()
	defer zeroBytes(aeadKey[:])
	defer zeroBytes(macKey[:])

	wantHostMAC := pairingConfirmMAC(macKey, sess.sessionID, "host")
	if subtle.ConstantTimeCompare(hostConfirm.ConfirmMac, wantHostMAC) != 1 {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "host confirmation MAC mismatch")
		return
	}

	var bundle pbv1.PairingBundle
	if err := readTypedProtoFrame(reader, pairingFrameBundle, &bundle); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "failed reading pairing bundle")
		return
	}
	payload, err := OpenPairingBundle(aeadKey, transcriptHash, &bundle)
	if err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "failed decrypting pairing bundle")
		return
	}
	defer zeroBytes(payload.DeviceKeySeed)
	defer zeroBytes(payload.SelfGroupSecret)

	cert := payload.GetDeviceCertificate()
	if err := ppcrypto.VerifyDeviceCertificate(cert, ps.clock().UTC()); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "invalid issued device certificate")
		return
	}
	if !bytes.Equal(cert.UserPubKey, expectedUserPub) {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "certificate user_pub_key does not match host")
		return
	}
	if len(payload.DeviceKeySeed) != ed25519.SeedSize {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "invalid device_key_seed length")
		return
	}
	devicePriv := ed25519.NewKeyFromSeed(payload.DeviceKeySeed)
	defer zeroBytes(devicePriv)

	if err := ps.identity.AdoptPairedDevice(devicePriv, cert, payload.SelfGroupSecret); err != nil {
		ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "adopt paired device failed")
		return
	}

	if ps.paths.DeviceKeyPath != "" && len(ps.passphrase) > 0 {
		if err := ppcrypto.SavePairedDeviceFiles(ps.paths.DeviceKeyPath, ps.paths.NodeKeyPath, ps.paths.DeviceCertPath, ps.identity, ps.passphrase); err != nil {
			ps.failHostSession(sess, pbv1.PairingSessionState_PAIRING_STATE_FAILED, "persist paired device files failed")
			return
		}
		if ps.paths.UserKeyPath != "" {
			_ = os.Remove(ps.paths.UserKeyPath)
		}
	}

	certBytes, err := ppcrypto.MarshalDeterministic(cert)
	if err == nil && ps.repo != nil {
		_ = ps.repo.UpsertDevice(ps.ctx, storage.DeviceRecord{
			DeviceID:     ps.identity.DeviceID(),
			UserID:       ps.identity.UserID(),
			DeviceName:   cert.DeviceName,
			NodePubKey:   ps.identity.NodePublicKey(),
			DevicePubKey: ps.identity.DevicePublicKey(),
			Status:       storage.DeviceStatusActive,
			IssuedAt:     cert.IssuedAt,
			ExpiresAt:    cert.ExpiresAt,
			CertBytes:    certBytes,
		})
	}

	if ps.hooks != nil {
		if err := ps.hooks.OnDevicePaired(ps.ctx, payload.SelfGroupId, payload.SelfGroupSecret, payload.HostAddrs); err != nil {
			ps.logger.Warn("post-pairing Tier 0 hook returned error", "err", err)
		}
	}

	joinerMAC := pairingConfirmMAC(macKey, sess.sessionID, "joiner")
	_ = writeTypedProtoFrame(s, pairingFrameConfirm, &pbv1.PairingConfirm{
		SessionId:  sess.sessionID,
		Accepted:   true,
		ConfirmMac: joinerMAC,
	})

	sess.mu.Lock()
	sess.issuedCert = proto.Clone(cert).(*pbv1.DeviceCertificate)
	sess.state = pbv1.PairingSessionState_PAIRING_STATE_COMPLETED
	sess.errMsg = ""
	sess.zeroSecretsLocked()
	sess.mu.Unlock()

	ps.logger.Info("completed joiner device pairing", "session_id", sess.sessionID, "user_id", ps.identity.UserID(), "device_id", ps.identity.DeviceID())
}

func verifyNodePubMatchesPeer(nodePubBytes []byte, expectedPeer peer.ID) error {
	if len(nodePubBytes) != ed25519.PublicKeySize {
		return errors.New("invalid ed25519 node_pub_key length")
	}
	pub, err := libp2pcrypto.UnmarshalEd25519PublicKey(nodePubBytes)
	if err != nil {
		return fmt.Errorf("unmarshal node_pub_key: %w", err)
	}
	derivedID, err := peer.IDFromPublicKey(pub)
	if err != nil {
		return fmt.Errorf("derive peer id: %w", err)
	}
	if derivedID != expectedPeer {
		return fmt.Errorf("peer id mismatch (got %s, want %s)", derivedID, expectedPeer)
	}
	return nil
}
