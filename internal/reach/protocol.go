// Package reach implements the Milestone 16.1 port-mapping reachability
// self-test transport: an authenticated, one-shot peer-assisted dial over
// /peerpolis/reach/1.0.0.
//
// The daemon that owns a port mapping ("requester") asks one already-connected,
// DeviceCertificate-authenticated PeerPolis peer ("prober") to dial its mapped
// external endpoints. Every success is corroborated locally by the requester
// before it is reported as open; a prober's claim alone is never trusted.
// The package never creates, renews or deletes a port mapping and never
// contacts a third-party service.
package reach

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"sort"
	"strings"

	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"

	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// ProtocolID is the Milestone 16.1 reachability probe stream.
const ProtocolID protocol.ID = "/peerpolis/reach/1.0.0"

const (
	protocolVersion = uint32(1)
	// maxFrameBytes bounds control frames; the protocol never carries blobs.
	maxFrameBytes = 16 * 1024
	// maxTargets mirrors the wire limit.
	maxTargets = ppnet.MaxReachabilityTargets
	// signatureDomain is the domain separator for device signatures.
	signatureDomain = "peerpolis/reach/v1"
	// wireCapabilityV1 is advertised in hello_ack.
	wireCapabilityV1 = "reach_v1"
)

// Wire message types.
const (
	wireTypeHello     = "hello"
	wireTypeHelloAck  = "hello_ack"
	wireTypeRequest   = "probe_request"
	wireTypeResult    = "probe_result"
	wireTypeResultAck = "probe_result_ack"
)

type wireEnvelope struct {
	Type    string          `json:"t"`
	Payload json.RawMessage `json:"p,omitempty"`
}

type wireHello struct {
	Versions    []uint32 `json:"versions"`
	DeviceCert  []byte   `json:"device_cert"`
	ClientNonce []byte   `json:"client_nonce"`
	IssuedAtMS  int64    `json:"issued_at_ms"`
}

type wireHelloAck struct {
	Version       uint32   `json:"version"`
	DeviceCert    []byte   `json:"device_cert"`
	ServerNonce   []byte   `json:"server_nonce"`
	IssuedAtMS    int64    `json:"issued_at_ms"`
	MaxTargets    uint32   `json:"max_targets"`
	MaxDialMS     int64    `json:"max_dial_ms"`
	MaxConcurrent uint32   `json:"max_concurrent"`
	Capabilities  []string `json:"capabilities,omitempty"`
}

type wireTarget struct {
	Kind string `json:"kind"`
	IP   string `json:"ip"`
	Port uint32 `json:"port"`
}

type wireProbeRequest struct {
	RequestID string       `json:"request_id"`
	Nonce     []byte       `json:"nonce"`
	TimeoutMS int64        `json:"timeout_ms"`
	Targets   []wireTarget `json:"targets"`
	Signature []byte       `json:"signature"`
}

type wireTargetResult struct {
	Kind        string `json:"kind"`
	IP          string `json:"ip"`
	Port        uint32 `json:"port"`
	State       string `json:"state"`
	LatencyMS   uint64 `json:"latency_ms"`
	ErrorCode   string `json:"error_code,omitempty"`
	ProbePeerID string `json:"probe_peer_id,omitempty"`
	SourcePort  uint32 `json:"source_port,omitempty"`
}

type wireProbeResult struct {
	RequestID    string             `json:"request_id"`
	Nonce        []byte             `json:"nonce"`
	Targets      []wireTargetResult `json:"targets"`
	ElapsedMS    int64              `json:"elapsed_ms"`
	ErrorCode    string             `json:"error_code,omitempty"`
	RetryAfterMS int64              `json:"retry_after_ms,omitempty"`
	Signature    []byte             `json:"signature,omitempty"`
}

type wireCorroboration struct {
	Kind  string `json:"kind"`
	State string `json:"state"`
}

type wireProbeResultAck struct {
	RequestID    string              `json:"request_id"`
	Nonce        []byte              `json:"nonce"`
	Corroborated []wireCorroboration `json:"corroborated"`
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

func readFrame(r *bufio.Reader) (string, []byte, error) {
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return "", nil, fmt.Errorf("read frame length: %w", err)
	}
	if length == 0 || length > maxFrameBytes {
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

func newNonce() ([]byte, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}
	return nonce, nil
}

func newRequestID() (string, error) {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate request id: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

// canonicalTargets sorts and renders the exact signed target list. The format
// is fixed (kind|ip|port; sorted by kind, IP bytes, port) so both sides derive
// identical bytes without depending on JSON field order.
func canonicalTargets(targets []wireTarget) string {
	sorted := append([]wireTarget(nil), targets...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Kind != sorted[j].Kind {
			return sorted[i].Kind < sorted[j].Kind
		}
		if sorted[i].IP != sorted[j].IP {
			return sorted[i].IP < sorted[j].IP
		}
		return sorted[i].Port < sorted[j].Port
	})
	var b strings.Builder
	for _, t := range sorted {
		fmt.Fprintf(&b, "%s|%s|%d;", t.Kind, t.IP, t.Port)
	}
	return b.String()
}

// canonicalResults renders the exact signed result list.
func canonicalResults(results []wireTargetResult) string {
	sorted := append([]wireTargetResult(nil), results...)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Kind != sorted[j].Kind {
			return sorted[i].Kind < sorted[j].Kind
		}
		if sorted[i].IP != sorted[j].IP {
			return sorted[i].IP < sorted[j].IP
		}
		return sorted[i].Port < sorted[j].Port
	})
	var b strings.Builder
	for _, r := range sorted {
		fmt.Fprintf(&b, "%s|%s|%d|%s|%d|%d|%s;", r.Kind, r.IP, r.Port, r.State, r.LatencyMS, r.SourcePort, r.ErrorCode)
	}
	return b.String()
}

func noncePrefix(clientNonce, serverNonce []byte) string {
	return "client:" + hex.EncodeToString(clientNonce) + "|server:" + hex.EncodeToString(serverNonce) + "|"
}

// requestSignaturePayload is the digest signed by the requester.
func requestSignaturePayload(clientNonce, serverNonce []byte, targets []wireTarget) []byte {
	sum := sha256.Sum256([]byte(noncePrefix(clientNonce, serverNonce) + "targets:" + canonicalTargets(targets)))
	return sum[:]
}

// resultSignaturePayload is the digest signed by the prober.
func resultSignaturePayload(clientNonce, serverNonce []byte, probePeerID string, results []wireTargetResult) []byte {
	sum := sha256.Sum256([]byte(noncePrefix(clientNonce, serverNonce) + "probe:" + probePeerID + "|" + canonicalResults(results)))
	return sum[:]
}

// ipv4FromMultiaddr extracts the first IPv4 component of a multiaddr.
func ipv4FromMultiaddr(addr ma.Multiaddr) (netip.Addr, bool) {
	if addr == nil {
		return netip.Addr{}, false
	}
	for _, comp := range addr {
		switch comp.Protocol().Code {
		case ma.P_IP4:
			if ip, ok := netip.AddrFromSlice(comp.RawValue()); ok {
				return ip.Unmap(), true
			}
		}
	}
	return netip.Addr{}, false
}
