package contract

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// AuditProtocolID is the canonical libp2p stream protocol for Proof-of-Storage challenges.
	AuditProtocolID protocol.ID = "/peerpolis/audit/1.0.0"

	// AuditBlockSize is the BEP 52 16 KiB block size audited by StorageAuditChallenge.
	AuditBlockSize = 16 * 1024

	// DefaultAuditTimeout is the SPEC.md Section 4.4.7 response deadline (5 seconds).
	DefaultAuditTimeout = 5 * time.Second

	maxAuditFrameBytes = 256 * 1024
	auditNonceSize     = 32
)

// LocalBlockReader reads a raw 16 KiB block directly from disk for a local file matching (groupID, piecesRoot).
type LocalBlockReader interface {
	ReadLocalBlock(ctx context.Context, groupID string, piecesRoot []byte, blockIndex uint32) ([]byte, error)
}

// AuditResult captures the outcome of a single Proof-of-Storage challenge.
type AuditResult struct {
	ChallengeID   string
	GroupID       string
	TargetUserID  string
	TargetPeerID  string
	PiecesRoot    []byte
	BlockIndex    uint32
	Passed        bool
	FailureReason string
	Duration      time.Duration
}

// AuditorConfig configures the /peerpolis/audit/1.0.0 Proof-of-Storage protocol handler and challenger.
type AuditorConfig struct {
	Timeout time.Duration
	Clock   func() time.Time
	Logger  *slog.Logger
}

// Auditor implements the lightweight Proof-of-Storage protocol on /peerpolis/audit/1.0.0.
type Auditor struct {
	host        host.Host
	identity    *ppcrypto.Identity
	repo        *storage.Repository
	blockReader LocalBlockReader
	timeout     time.Duration
	clock       func() time.Time
	logger      *slog.Logger
}

// NewAuditor registers the /peerpolis/audit/1.0.0 stream handler on libp2pHost (when non-nil).
func NewAuditor(
	libp2pHost host.Host,
	identity *ppcrypto.Identity,
	repo *storage.Repository,
	blockReader LocalBlockReader,
	cfg AuditorConfig,
) (*Auditor, error) {
	if identity == nil || repo == nil {
		return nil, errors.New("new auditor: identity and repository are required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultAuditTimeout
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	a := &Auditor{
		host:        libp2pHost,
		identity:    identity,
		repo:        repo,
		blockReader: blockReader,
		timeout:     timeout,
		clock:       clock,
		logger:      logger,
	}
	if libp2pHost != nil {
		libp2pHost.SetStreamHandler(AuditProtocolID, a.handleAuditStream)
	}
	return a, nil
}

// Close unregisters the /peerpolis/audit/1.0.0 stream handler.
func (a *Auditor) Close() {
	if a != nil && a.host != nil {
		a.host.RemoveStreamHandler(AuditProtocolID)
	}
}

// Timeout returns the configured challenge/response deadline.
func (a *Auditor) Timeout() time.Duration {
	return a.timeout
}

// handleAuditStream serves inbound /peerpolis/audit/1.0.0 StorageAuditChallenge requests.
func (a *Auditor) handleAuditStream(s network.Stream) {
	defer func() { _ = s.Close() }()

	_ = s.SetDeadline(time.Now().Add(a.timeout))
	ctx, cancel := context.WithTimeout(context.Background(), a.timeout)
	defer cancel()

	reader := bufio.NewReader(s)
	env, err := readAuditEnvelope(reader)
	if err != nil {
		a.logger.Debug("audit inbound: read challenge frame failed", "err", err)
		_ = s.Reset()
		return
	}

	group, err := a.repo.GetGroup(ctx, env.GroupId)
	if err != nil || env.KeyEpoch != group.KeyEpoch {
		_ = s.Reset()
		return
	}

	plaintext, err := ppcrypto.OpenGroupEnvelope(env, group.GroupSecret)
	if err != nil {
		a.logger.Warn("audit inbound: rejected tampered envelope", "group_id", group.GroupID, "err", err)
		_ = s.Reset()
		return
	}

	var ch pbv1.StorageAuditChallenge
	if err := proto.Unmarshal(plaintext, &ch); err != nil {
		_ = s.Reset()
		return
	}
	if ch.ChallengeId == "" || ch.GroupId != group.GroupID || len(ch.PiecesRoot) != sha256.Size || len(ch.Nonce) != auditNonceSize {
		_ = s.Reset()
		return
	}
	if a.blockReader == nil {
		_ = s.Reset()
		return
	}

	// Read raw 16 KiB block directly from disk (never cached hashes).
	rawBlock, err := a.blockReader.ReadLocalBlock(ctx, group.GroupID, ch.PiecesRoot, ch.BlockIndex)
	if err != nil {
		a.logger.Debug("audit inbound: local block unavailable",
			"group_id", group.GroupID,
			"pieces_root", hex.EncodeToString(ch.PiecesRoot),
			"block_index", ch.BlockIndex,
			"err", err,
		)
		_ = s.Reset()
		return
	}

	resp := &pbv1.StorageAuditResponse{
		ChallengeId: ch.ChallengeId,
		ProofHash:   ppcrypto.ComputeStorageAuditProof(ch.Nonce, rawBlock),
	}
	if err := a.identity.SignStorageAuditResponse(resp); err != nil {
		_ = s.Reset()
		return
	}

	respBytes, err := ppcrypto.MarshalDeterministic(resp)
	if err != nil {
		_ = s.Reset()
		return
	}
	respEnv, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, respBytes)
	if err != nil {
		_ = s.Reset()
		return
	}
	if err := writeAuditEnvelope(s, respEnv); err != nil {
		_ = s.Reset()
		return
	}
	_ = s.CloseWrite()
}

// ChallengePeer sends a StorageAuditChallenge to targetPeerID for (groupID, piecesRoot, blockIndex)
// and validates the responder's signed proof against expectedBlockBytes within a.timeout.
func (a *Auditor) ChallengePeer(
	ctx context.Context,
	groupID string,
	targetPeerID peer.ID,
	targetUserID string,
	piecesRoot []byte,
	blockIndex uint32,
	expectedBlockBytes []byte,
) (*AuditResult, error) {
	if a.host == nil {
		return nil, errors.New("audit challenge: libp2p host is not configured")
	}
	if groupID == "" || targetPeerID == "" || targetUserID == "" || len(piecesRoot) != sha256.Size || len(expectedBlockBytes) == 0 {
		return nil, errors.New("audit challenge: invalid arguments")
	}

	group, err := a.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("audit challenge: load group %s: %w", groupID, err)
	}
	peerRec, err := a.repo.GetPeer(ctx, targetUserID)
	if err != nil {
		return nil, fmt.Errorf("audit challenge: load target peer %s: %w", targetUserID, err)
	}

	var idBytes [16]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return nil, fmt.Errorf("audit challenge: generate challenge_id: %w", err)
	}
	nonce := make([]byte, auditNonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("audit challenge: generate nonce: %w", err)
	}

	challengeID := hex.EncodeToString(idBytes[:])
	ch := &pbv1.StorageAuditChallenge{
		ChallengeId: challengeID,
		GroupId:     groupID,
		PiecesRoot:  append([]byte(nil), piecesRoot...),
		BlockIndex:  blockIndex,
		Nonce:       nonce,
	}

	res := &AuditResult{
		ChallengeID:  challengeID,
		GroupID:      groupID,
		TargetUserID: targetUserID,
		TargetPeerID: targetPeerID.String(),
		PiecesRoot:   append([]byte(nil), piecesRoot...),
		BlockIndex:   blockIndex,
	}

	started := time.Now()
	auditCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()

	s, err := a.host.NewStream(auditCtx, targetPeerID, AuditProtocolID)
	if err != nil {
		res.Duration = time.Since(started)
		res.FailureReason = fmt.Sprintf("open audit stream: %v", err)
		return res, nil
	}
	defer func() { _ = s.Close() }()
	_ = s.SetDeadline(time.Now().Add(a.timeout))

	chBytes, err := ppcrypto.MarshalDeterministic(ch)
	if err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("audit challenge: marshal: %w", err)
	}
	env, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, chBytes)
	if err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("audit challenge: seal: %w", err)
	}
	if err := writeAuditEnvelope(s, env); err != nil {
		_ = s.Reset()
		res.Duration = time.Since(started)
		res.FailureReason = fmt.Sprintf("write challenge: %v", err)
		return res, nil
	}
	_ = s.CloseWrite()

	reader := bufio.NewReader(s)
	respEnv, err := readAuditEnvelope(reader)
	res.Duration = time.Since(started)
	if err != nil {
		res.FailureReason = fmt.Sprintf("read response: %v", err)
		return res, nil
	}
	if respEnv.GroupId != group.GroupID || respEnv.KeyEpoch != group.KeyEpoch {
		res.FailureReason = "response envelope group/epoch mismatch"
		return res, nil
	}

	respPlain, err := ppcrypto.OpenGroupEnvelope(respEnv, group.GroupSecret)
	if err != nil {
		res.FailureReason = fmt.Sprintf("decrypt response: %v", err)
		return res, nil
	}
	var resp pbv1.StorageAuditResponse
	if err := proto.Unmarshal(respPlain, &resp); err != nil {
		res.FailureReason = fmt.Sprintf("unmarshal response: %v", err)
		return res, nil
	}

	if err := ValidateAuditResponse(challengeID, ed25519.PublicKey(peerRec.UserPubKey), nonce, expectedBlockBytes, &resp); err != nil {
		res.FailureReason = err.Error()
		return res, nil
	}

	res.Passed = true
	return res, nil
}

// ValidateAuditResponse verifies challenge_id binding, deterministic Ed25519 responder signature,
// and constant-time equality of proof_hash against SHA256(nonce || expectedBlockBytes).
func ValidateAuditResponse(
	expectedChallengeID string,
	responderPub ed25519.PublicKey,
	nonce []byte,
	expectedBlockBytes []byte,
	resp *pbv1.StorageAuditResponse,
) error {
	if resp == nil {
		return errors.New("nil audit response")
	}
	if resp.ChallengeId != expectedChallengeID {
		return fmt.Errorf("challenge_id mismatch (got %q, want %q)", resp.ChallengeId, expectedChallengeID)
	}
	if err := ppcrypto.VerifyStorageAuditResponse(responderPub, resp); err != nil {
		return fmt.Errorf("verify signature: %w", err)
	}
	expectedProof := ppcrypto.ComputeStorageAuditProof(nonce, expectedBlockBytes)
	if !hmac.Equal(resp.ProofHash, expectedProof) {
		return errors.New("proof_hash mismatch (missing or corrupted block)")
	}
	return nil
}

func writeAuditEnvelope(w io.Writer, env *pbv1.EncryptedGroupEnvelope) error {
	raw, err := ppcrypto.MarshalDeterministic(env)
	if err != nil {
		return fmt.Errorf("marshal audit envelope: %w", err)
	}
	if len(raw) > maxAuditFrameBytes {
		return fmt.Errorf("audit frame too large: %d", len(raw))
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(raw)))
	if _, err := w.Write(lenBuf[:n]); err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

func readAuditEnvelope(r *bufio.Reader) (*pbv1.EncryptedGroupEnvelope, error) {
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if length == 0 || length > maxAuditFrameBytes {
		return nil, fmt.Errorf("invalid audit frame length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	var env pbv1.EncryptedGroupEnvelope
	if err := proto.Unmarshal(buf, &env); err != nil {
		return nil, err
	}
	return &env, nil
}
