package source

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	defaultRequesterTimeout = 45 * time.Minute
	requesterReadWindow     = 2 * time.Minute
)

// RequesterRequest asks a source peer to materialise one file of a torrent.
type RequesterRequest struct {
	PeerID       string
	Multiaddr    string
	InfoHash     string
	FileIndex    int32
	ExpectedSize uint64
	Metainfo     []byte
	Timeout      time.Duration
}

// RejectedError carries a category-only rejection reason from the source peer.
type RejectedError struct{ Reason string }

func (e *RejectedError) Error() string {
	return "debrid source rejected: " + e.Reason
}

type requesterState struct {
	mu sync.Mutex

	requestID     string
	peerID        string
	infoHash      string
	fileIndex     int32
	state         string
	verifiedBytes uint64
	hints         []string
	errorCode     string
	updatedAt     time.Time
	cancel        context.CancelFunc
	stream        network.Stream
}

func (r *requesterState) close() {
	if r.cancel != nil {
		r.cancel()
	}
	if r.stream != nil {
		_ = r.stream.Close()
	}
}

func (r *requesterState) set(state string, verified uint64, hints []string, errorCode string) {
	r.mu.Lock()
	r.state = state
	if verified > r.verifiedBytes {
		r.verifiedBytes = verified
	}
	if len(hints) > 0 {
		r.hints = append([]string(nil), hints...)
	}
	r.errorCode = errorCode
	r.updatedAt = time.Now().UTC()
	r.mu.Unlock()
}

// RequestSource dials a source peer, authenticates with the local
// DeviceCertificate, submits a hash-only request, and tracks status in the
// background. The caller polls GetSourceStatus for updates.
func (s *Service) RequestSource(parent context.Context, req RequesterRequest) (string, pbv1.DebridSourceState, error) {
	hash, err := NormalizeInfoHash(req.InfoHash)
	if err != nil {
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, err
	}
	if req.FileIndex < 0 {
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, fmt.Errorf("source: negative file index")
	}
	if err := VerifyMetainfo(req.Metainfo, hash); err != nil {
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, err
	}
	peerID, err := s.resolveSourcePeer(parent, req)
	if err != nil {
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, err
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = defaultRequesterTimeout
	}
	ctx, cancel := context.WithTimeout(s.ctx, timeout)
	stream, err := s.deps.Host.Raw().NewStream(ctx, peerID, ProtocolID)
	if err != nil {
		cancel()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, fmt.Errorf("source: dial peer: %w", err)
	}
	requestID := randomID()
	hello := wireHello{
		Versions:    []uint32{protocolVersion},
		DeviceCert:  mustMarshalCert(s.deps.Identity),
		ClientNonce: mustRandom(16),
		IssuedAtMS:  s.clock().UTC().UnixMilli(),
	}
	_ = stream.SetDeadline(time.Now().Add(handshakeTimeout))
	if err := writeFrame(stream, wireTypeHello, hello); err != nil {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, fmt.Errorf("source: send hello: %w", err)
	}
	br := bufio.NewReader(stream)
	typ, payload, err := readFrame(br, maxFrameBytes)
	if err != nil {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: handshake failed")
	}
	if typ == wireTypeRejected {
		rej, _ := decodePayload[wireRejected](payload)
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_REJECTED, &RejectedError{Reason: sanitizeReason(rej.Reason)}
	}
	if typ != wireTypeHelloAck {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: unexpected handshake frame")
	}
	ack, err := decodePayload[wireHelloAck](payload)
	if err != nil {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: invalid handshake response")
	}
	if ack.Version != protocolVersion || ack.PeerID != peerID.String() {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: handshake peer/version mismatch")
	}
	_ = stream.SetDeadline(time.Now().Add(requestTimeout))
	if err := writeFrame(stream, wireTypeRequest, wireRequest{
		RequestID:    requestID,
		InfoHash:     hash,
		FileIndex:    req.FileIndex,
		ExpectedSize: req.ExpectedSize,
		Metainfo:     req.Metainfo,
	}); err != nil {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, fmt.Errorf("source: send request: %w", err)
	}
	typ, payload, err = readFrame(br, maxFrameBytes)
	if err != nil {
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: request not acknowledged")
	}
	switch typ {
	case wireTypeRejected:
		rej, _ := decodePayload[wireRejected](payload)
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_REJECTED, &RejectedError{Reason: sanitizeReason(rej.Reason)}
	case wireTypeAccepted:
	default:
		cancel()
		_ = stream.Close()
		return "", pbv1.DebridSourceState_DEBRID_SOURCE_STATE_UNSPECIFIED, errors.New("source: unexpected acknowledgement")
	}
	_ = stream.SetDeadline(time.Time{})

	state := &requesterState{
		requestID: requestID,
		peerID:    peerID.String(),
		infoHash:  hash,
		fileIndex: req.FileIndex,
		state:     stateQueued,
		updatedAt: s.clock().UTC(),
		cancel:    cancel,
		stream:    stream,
	}
	s.mu.Lock()
	s.requesters[requestID] = state
	s.mu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.readRequesterStatus(ctx, state, br)
	}()
	return requestID, pbv1.DebridSourceState_DEBRID_SOURCE_STATE_QUEUED, nil
}

func (s *Service) resolveSourcePeer(ctx context.Context, req RequesterRequest) (peer.ID, error) {
	if strings.TrimSpace(req.Multiaddr) != "" {
		pid, err := s.deps.Host.ConnectMultiaddr(ctx, strings.TrimSpace(req.Multiaddr))
		if err != nil {
			return "", fmt.Errorf("source: connect multiaddr: %w", err)
		}
		return pid, nil
	}
	raw := strings.TrimSpace(req.PeerID)
	if raw == "" {
		return "", errors.New("source: peer_id or multiaddr is required")
	}
	pid, err := peer.Decode(raw)
	if err != nil {
		return "", fmt.Errorf("source: invalid peer id: %w", err)
	}
	return pid, nil
}

func (s *Service) readRequesterStatus(ctx context.Context, st *requesterState, br *bufio.Reader) {
	stream, _ := st.stream, error(nil)
	for {
		select {
		case <-ctx.Done():
			st.set(stateCancelled, 0, nil, errCancelled)
			s.scheduleRequesterCleanup(st.requestID)
			return
		default:
		}
		_ = stream.SetReadDeadline(time.Now().Add(requesterReadWindow))
		typ, payload, err := readFrame(br, maxFrameBytes)
		if err != nil {
			if ctx.Err() != nil {
				st.set(stateCancelled, 0, nil, errCancelled)
			} else {
				st.set(stateFailed, 0, nil, errTimeout)
			}
			s.scheduleRequesterCleanup(st.requestID)
			_ = stream.Close()
			return
		}
		if typ != wireTypeStatus {
			continue
		}
		status, err := decodePayload[wireStatus](payload)
		if err != nil {
			continue
		}
		st.set(status.State, status.VerifiedBytes, status.PeerAddrs, status.ErrorCode)
		if isTerminalState(status.State) {
			s.scheduleRequesterCleanup(st.requestID)
			_ = stream.Close()
			return
		}
	}
}

// scheduleRequesterCleanup keeps a terminal status queryable for a bounded
// window, then drops it.
func (s *Service) scheduleRequesterCleanup(requestID string) {
	time.AfterFunc(10*time.Minute, func() {
		s.mu.Lock()
		st := s.requesters[requestID]
		s.mu.Unlock()
		if st == nil {
			return
		}
		st.mu.Lock()
		terminal := isTerminalState(st.state)
		st.mu.Unlock()
		if terminal {
			s.mu.Lock()
			delete(s.requesters, requestID)
			s.mu.Unlock()
		}
	})
}

// GetSourceStatus reports the latest requester-side status for requestID.
func (s *Service) GetSourceStatus(requestID string) (*pbv1.GetDebridSourceStatusResponse, bool) {
	s.mu.Lock()
	st := s.requesters[strings.TrimSpace(requestID)]
	s.mu.Unlock()
	if st == nil {
		return nil, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return &pbv1.GetDebridSourceStatusResponse{
		RequestId:     st.requestID,
		State:         protoState(st.state),
		VerifiedBytes: st.verifiedBytes,
		SwarmHints:    append([]string(nil), st.hints...),
		ErrorCode:     st.errorCode,
		UpdatedAtMs:   st.updatedAt.UnixMilli(),
	}, true
}

func (s *Service) closeRequestersLocked() {
	for _, st := range s.requesters {
		st.close()
	}
}

func mustMarshalCert(id certProvider) []byte {
	cert := id.DeviceCertificate()
	if cert == nil {
		return nil
	}
	raw, err := proto.Marshal(cert)
	if err != nil {
		return nil
	}
	return raw
}

// certProvider is the subset of *crypto.Identity needed by the client handshake.
type certProvider interface {
	DeviceCertificate() *pbv1.DeviceCertificate
}
