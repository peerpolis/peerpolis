// Package source implements the optional Core M18 "Debrid Source Peer" role:
// an owner-account peer that materialises a requested torrent on its own device
// and seeds it on the normal public BitTorrent plane. The owner's client keeps
// the provider key and mints the link; the daemon only coordinates requests,
// policy, budgets and status. No credential, provider URL, tracker or group
// identifier crosses the peer-to-peer control stream.
package source

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// ProtocolID is the Milestone 18 Debrid source control stream.
const ProtocolID protocol.ID = "/peerpolis/debrid/1.0.0"

const (
	protocolVersion = uint32(1)
	// maxFrameBytes mirrors the sync framing cap (dag_sync.go maxSyncFrameBytes).
	maxFrameBytes = 4 * 1024 * 1024
	// maxMetainfoBytes bounds the optional hash-verified metainfo blob.
	maxMetainfoBytes = 2 * 1024 * 1024
	// maxControlBytes bounds ordinary control messages.
	maxControlBytes = 64 * 1024
	// maxFillFiles bounds the fill-event file summary sent to the owner client.
	maxFillFiles = 2000
	// maxFillFileBytes bounds the serialized fill-event file summary.
	maxFillFileBytes = 512 * 1024
)

// Wire capabilities are additive strings exchanged in hello/hello_ack. Unknown
// values are ignored and the absence of a value means "not supported".
const (
	capabilityCancelFillV1   = "cancel_fill_v1"
	capabilitySeedingStateV1 = "seeding_state_v1"
)

// Cancel outcomes carried by wireStatus.cancel_outcome (Milestone 18.1).
const (
	cancelOutcomeStopped            = "STOPPED"
	cancelOutcomeContinuesRetention = "CONTINUES_RETENTION"
	cancelOutcomeAlreadyTerminal    = "ALREADY_TERMINAL"
)

// Wire message types.
const (
	wireTypeHello    = "hello"
	wireTypeHelloAck = "hello_ack"
	wireTypeRequest  = "request"
	wireTypeAccepted = "accepted"
	wireTypeRejected = "rejected"
	wireTypeStatus   = "status"
	wireTypeCancel   = "cancel"
)

// Source states (wire + proto mapping lives in state.go).
const (
	stateQueued    = "QUEUED"
	stateFetching  = "FETCHING"
	stateVerified  = "VERIFIED"
	stateSeeding   = "SEEDING"
	stateExpired   = "EXPIRED"
	stateFailed    = "FAILED"
	stateCancelled = "CANCELLED"
	stateRejected  = "REJECTED"
)

// Error categories. These are the only provider-adjacent information a peer
// ever sees: never a provider name, host, URL, account, or response body.
const (
	errUnauthorized      = "UNAUTHORIZED"
	errPolicyDenied      = "POLICY_DENIED"
	errQuotaExceeded     = "QUOTA_EXCEEDED"
	errBudgetExhausted   = "BUDGET_EXHAUSTED"
	errInvalidHash       = "INVALID_HASH"
	errInvalidMetainfo   = "INVALID_METAINFO"
	errFileTooLarge      = "FILE_TOO_LARGE"
	errQueueFull         = "QUEUE_FULL"
	errOwnerOffline      = "SOURCE_OWNER_OFFLINE"
	errProviderUnavail   = "PROVIDER_UNAVAILABLE"
	errProviderRateLimit = "PROVIDER_RATE_LIMITED"
	errProviderNoCache   = "PROVIDER_NO_CACHE"
	errTimeout           = "TIMEOUT"
	errCancelled         = "CANCELLED"
	errInternal          = "INTERNAL"
	// Milestone 18.1 additive categories.
	errMetaInfoUnavailable = "METAINFO_UNAVAILABLE"
	errUnverified          = "UNVERIFIED"
	errInterrupted         = "INTERRUPTED"
	errAlreadyTerminal     = "ALREADY_TERMINAL"
	errNotCancellable      = "NOT_CANCELLABLE"
	errUnsupported         = "UNSUPPORTED"
)

// wireEnvelope is the JSON body inside one uvarint length-prefixed frame.
type wireEnvelope struct {
	Type    string          `json:"t"`
	Payload json.RawMessage `json:"p,omitempty"`
}

type wireHello struct {
	Versions     []uint32 `json:"versions"`
	DeviceCert   []byte   `json:"device_cert"`
	ClientNonce  []byte   `json:"client_nonce"`
	IssuedAtMS   int64    `json:"issued_at_ms"`
	Capabilities []string `json:"capabilities,omitempty"`
}

type wireHelloAck struct {
	Version              uint32   `json:"version"`
	SessionID            string   `json:"session_id"`
	PeerID               string   `json:"peer_id"`
	ServerNonce          []byte   `json:"server_nonce,omitempty"`
	MaxFileBytes         uint64   `json:"max_file_bytes"`
	MaxConcurrent        uint32   `json:"max_concurrent"`
	MaxRequestsPerMinute uint32   `json:"max_requests_per_minute"`
	PeerAddrs            []string `json:"peer_addrs,omitempty"`
	Capabilities         []string `json:"capabilities,omitempty"`
}

type wireRequest struct {
	RequestID    string `json:"request_id"`
	InfoHash     string `json:"info_hash"`
	FileIndex    int32  `json:"file_index"`
	ExpectedSize uint64 `json:"expected_size,omitempty"`
	Metainfo     []byte `json:"metainfo,omitempty"`
}

type wireAccepted struct {
	RequestID     string `json:"request_id"`
	QueuePosition int    `json:"queue_position"`
	ETAMS         int64  `json:"eta_ms,omitempty"`
}

type wireRejected struct {
	RequestID    string `json:"request_id,omitempty"`
	Reason       string `json:"reason"`
	RetryAfterMS int64  `json:"retry_after_ms,omitempty"`
}

type wireStatus struct {
	RequestID     string   `json:"request_id"`
	State         string   `json:"state"`
	VerifiedBytes uint64   `json:"verified_bytes,omitempty"`
	PeerAddrs     []string `json:"peer_addrs,omitempty"`
	Metainfo      []byte   `json:"metainfo,omitempty"`
	ErrorCode     string   `json:"error_code,omitempty"`
	CancelOutcome string   `json:"cancel_outcome,omitempty"`
}

type wireCancel struct {
	RequestID string `json:"request_id"`
}

func writeFrame(w io.Writer, typ string, payload any) error {
	var raw json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("marshal %s payload: %w", typ, err)
		}
		raw = b
	}
	body, err := json.Marshal(wireEnvelope{Type: typ, Payload: raw})
	if err != nil {
		return fmt.Errorf("marshal %s envelope: %w", typ, err)
	}
	if len(body) > maxFrameBytes {
		return fmt.Errorf("%s frame too large: %d bytes", typ, len(body))
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(body)))
	if _, err := w.Write(lenBuf[:n]); err != nil {
		return fmt.Errorf("write %s frame length: %w", typ, err)
	}
	if _, err := w.Write(body); err != nil {
		return fmt.Errorf("write %s frame body: %w", typ, err)
	}
	return nil
}

func readFrame(r *bufio.Reader, maxBytes uint64) (string, []byte, error) {
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return "", nil, fmt.Errorf("read frame length: %w", err)
	}
	if length == 0 || length > maxBytes {
		return "", nil, fmt.Errorf("invalid frame length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", nil, fmt.Errorf("read frame body: %w", err)
	}
	var env wireEnvelope
	if err := json.Unmarshal(buf, &env); err != nil {
		return "", nil, fmt.Errorf("unmarshal envelope: %w", err)
	}
	if env.Type == "" {
		return "", nil, errors.New("envelope missing type")
	}
	return env.Type, env.Payload, nil
}

func decodePayload[T any](payload []byte) (T, error) {
	var out T
	if len(payload) == 0 {
		return out, errors.New("missing payload")
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return out, fmt.Errorf("decode payload: %w", err)
	}
	return out, nil
}

// NormalizeInfoHash validates a canonical lowercase hex infohash (40 v1 or 64
// v2 bytes) and rejects zero hashes.
func NormalizeInfoHash(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch len(s) {
	case 40:
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != 20 {
			return "", fmt.Errorf("%w: invalid 40-char hex info_hash", errInvalidHashErr)
		}
		var h metainfo.Hash
		copy(h[:], b)
		if h.IsZero() {
			return "", fmt.Errorf("%w: zero info_hash", errInvalidHashErr)
		}
	case 64:
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != infohash_v2.Size {
			return "", fmt.Errorf("%w: invalid 64-char hex info_hash", errInvalidHashErr)
		}
		zero := true
		for _, v := range b {
			if v != 0 {
				zero = false
				break
			}
		}
		if zero {
			return "", fmt.Errorf("%w: zero info_hash", errInvalidHashErr)
		}
	default:
		return "", fmt.Errorf("%w: length %d (want 40 or 64 hex chars)", errInvalidHashErr, len(s))
	}
	return s, nil
}

// VerifyMetainfo checks that a metainfo blob hashes to infoHash. Metainfo is
// data, not a credential: its hash is the identity.
func VerifyMetainfo(data []byte, infoHash string) error {
	if len(data) == 0 {
		return nil
	}
	if len(data) > maxMetainfoBytes {
		return fmt.Errorf("%w: metainfo too large", errInvalidMetainfoErr)
	}
	mi, err := metainfo.Load(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("%w: parse metainfo", errInvalidMetainfoErr)
	}
	switch len(infoHash) {
	case 40:
		if mi.HashInfoBytes().HexString() != infoHash {
			return fmt.Errorf("%w: v1 infohash mismatch", errInvalidMetainfoErr)
		}
	case 64:
		got := infohash_v2.HashBytes(mi.InfoBytes)
		if hex.EncodeToString(got[:]) != infoHash {
			return fmt.Errorf("%w: v2 infohash mismatch", errInvalidMetainfoErr)
		}
	default:
		return fmt.Errorf("%w: invalid info hash", errInvalidHashErr)
	}
	return nil
}

// Sentinel errors used by API error mapping; callers use errors.Is.
var (
	errInvalidHashErr     = errors.New("invalid info_hash")
	errInvalidMetainfoErr = errors.New("invalid metainfo")
	errSourceDisabledErr  = errors.New("debrid source role disabled")
	errSourcePolicyErr    = errors.New("debrid source request denied by policy")
	errSourceQuotaErr     = errors.New("debrid source quota exceeded")
	errSourceBudgetErr    = errors.New("debrid source daily budget exhausted")
	errSourceQueueErr     = errors.New("debrid source queue full")
	errSourceNotFoundErr  = errors.New("debrid source request not found")
	errMetaInfoUnavailErr = errors.New("debrid source metainfo unavailable")
	errNotCancellableErr  = errors.New("debrid source request is not cancellable")
	errAlreadyTerminalErr = errors.New("debrid source request is already terminal")
)

// ErrRequestNotFound is returned by the lifecycle API when no local row matches
// the requested id and role. It is distinct from a terminal-but-existing row.
var ErrRequestNotFound = errors.New("debrid source request not found")

// CategoryOf maps internal source errors to the public error vocabulary used on
// the wire and by the local gRPC API. It never returns provider detail.
func CategoryOf(err error) string {
	if err == nil {
		return ""
	}
	var rejected *RejectedError
	if errors.As(err, &rejected) {
		return sanitizeReason(rejected.Reason)
	}
	switch {
	case errors.Is(err, errInvalidHashErr):
		return errInvalidHash
	case errors.Is(err, errInvalidMetainfoErr):
		return errInvalidMetainfo
	case errors.Is(err, errSourceDisabledErr):
		return errPolicyDenied
	case errors.Is(err, errSourcePolicyErr):
		return errPolicyDenied
	case errors.Is(err, errSourceQuotaErr):
		return errQuotaExceeded
	case errors.Is(err, errSourceBudgetErr):
		return errBudgetExhausted
	case errors.Is(err, errSourceQueueErr):
		return errQueueFull
	case errors.Is(err, errSourceNotFoundErr):
		return errInternal
	case errors.Is(err, errMetaInfoUnavailErr):
		return errMetaInfoUnavailable
	case errors.Is(err, errNotCancellableErr):
		return errNotCancellable
	case errors.Is(err, errAlreadyTerminalErr):
		return errAlreadyTerminal
	default:
		return errInternal
	}
}
