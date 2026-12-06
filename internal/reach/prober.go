package reach

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/proto"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// deviceCertificateSkew mirrors the M18 control-stream rule.
	deviceCertificateSkew = 10 * time.Minute
	// maxPeerLimiters bounds the per-requester rate-limiter map.
	maxPeerLimiters = 256
)

// ProbeDialResult is the outcome of one prober-initiated dial.
type ProbeDialResult struct {
	State       ppnet.ReachabilityTargetState
	Latency     time.Duration
	ErrorCode   string
	ProbePeerID string
	SourcePort  uint16
}

// ProbeDialer performs the actual connection attempts for one probe request.
// A fresh instance is created per request and always closed afterwards.
type ProbeDialer interface {
	DialLibp2p(ctx context.Context, ip netip.Addr, port uint16, transport ppnet.ReachabilityTestTransport, requester peer.ID) ProbeDialResult
	DialTCP(ctx context.Context, ip netip.Addr, port uint16) ProbeDialResult
	Close() error
}

// ProbeDialerFactory creates a dialer for one request. Tests inject fakes.
type ProbeDialerFactory func() (ProbeDialer, error)

type prober struct {
	svc      *Service
	cfg      Config
	global   *rate.Limiter
	sem      chan struct{}
	mu       sync.Mutex
	peers    map[peer.ID]*rate.Limiter
	inflight map[peer.ID]int
}

func newProber(s *Service) *prober {
	return &prober{
		svc:      s,
		cfg:      s.cfg,
		global:   rate.NewLimiter(rate.Every(time.Minute/time.Duration(s.cfg.ProberRequestsPerMinute)), s.cfg.ProberRequestsPerMinute),
		sem:      make(chan struct{}, s.cfg.MaxConcurrentProbes),
		peers:    make(map[peer.ID]*rate.Limiter),
		inflight: make(map[peer.ID]int),
	}
}

func (p *prober) close() {
	p.mu.Lock()
	p.peers = make(map[peer.ID]*rate.Limiter)
	p.inflight = make(map[peer.ID]int)
	p.mu.Unlock()
}

func (p *prober) peerLimiter(pid peer.ID) *rate.Limiter {
	p.mu.Lock()
	defer p.mu.Unlock()
	if lim, ok := p.peers[pid]; ok {
		return lim
	}
	if len(p.peers) >= maxPeerLimiters {
		for k := range p.peers {
			delete(p.peers, k)
			break
		}
	}
	every := time.Minute / time.Duration(p.cfg.ProberPerPeerPerMinute)
	if every <= 0 {
		every = time.Second
	}
	lim := rate.NewLimiter(rate.Every(every), 1)
	p.peers[pid] = lim
	return lim
}

// allow consumes one request slot for pid, or reports a retry delay.
func (p *prober) allow(pid peer.ID) (bool, time.Duration) {
	now := time.Now()
	perPeerEvery := time.Minute / time.Duration(p.cfg.ProberPerPeerPerMinute)
	if perPeerEvery <= 0 {
		perPeerEvery = time.Second
	}
	globalRes := p.global.ReserveN(now, 1)
	if !globalRes.OK() {
		return false, time.Second
	}
	peerRes := p.peerLimiter(pid).ReserveN(now, 1)
	if !peerRes.OK() {
		globalRes.CancelAt(now)
		return false, perPeerEvery
	}
	globalDelay, peerDelay := globalRes.DelayFrom(now), peerRes.DelayFrom(now)
	if globalDelay > 0 || peerDelay > 0 {
		globalRes.CancelAt(now)
		peerRes.CancelAt(now)
		if peerDelay > globalDelay {
			return false, peerDelay
		}
		return false, globalDelay
	}
	return true, 0
}

func (p *prober) acquirePeer(pid peer.ID) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inflight[pid] >= p.cfg.MaxConcurrentPerPeer {
		return false
	}
	p.inflight[pid]++
	return true
}

func (p *prober) releasePeer(pid peer.ID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := p.inflight[pid]; n > 0 {
		n--
		if n == 0 {
			delete(p.inflight, pid)
			return
		}
		p.inflight[pid] = n
	}
}

// handleStream serves one /peerpolis/reach/1.0.0 request.
func (p *prober) handleStream(st network.Stream) {
	remote := st.Conn().RemotePeer()
	// Only direct, non-limited connections may act as a reachability prober:
	// a relayed requester cannot prove ownership of a public IP.
	if st.Conn().Stat().Limited || isCircuitAddr(st.Conn().RemoteMultiaddr()) {
		p.svc.recordProberRequest("rejected")
		_ = st.Reset()
		return
	}
	select {
	case p.sem <- struct{}{}:
		defer func() { <-p.sem }()
	default:
		p.svc.recordProberRequest("rejected")
		_ = st.Reset()
		return
	}
	if !p.acquirePeer(remote) {
		p.svc.recordProberRequest("rejected")
		_ = st.Reset()
		return
	}
	defer p.releasePeer(remote)
	defer st.Close()

	now := p.svc.now()
	st.SetDeadline(now.Add(p.cfg.HandshakeTimeout))
	br := bufio.NewReader(st)
	typ, payload, err := readFrame(br)
	if err != nil || typ != wireTypeHello {
		return
	}
	hello, err := decodePayload[wireHello](payload)
	if err != nil || len(hello.DeviceCert) == 0 || len(hello.ClientNonce) == 0 {
		return
	}
	cert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(hello.DeviceCert, cert); err != nil {
		return
	}
	if err := control.VerifyDeviceCertMatchesPeer(cert, remote, now); err != nil {
		return
	}
	if hello.IssuedAtMS <= 0 || absDuration(now.Sub(time.UnixMilli(hello.IssuedAtMS))) > deviceCertificateSkew {
		return
	}

	serverNonce, err := newNonce()
	if err != nil {
		return
	}
	ack := wireHelloAck{
		Version:       protocolVersion,
		DeviceCert:    mustMarshalCertificate(p.svc.identity),
		ServerNonce:   serverNonce,
		IssuedAtMS:    now.UnixMilli(),
		MaxTargets:    maxTargets,
		MaxDialMS:     p.cfg.DialTimeout.Milliseconds(),
		MaxConcurrent: uint32(p.cfg.MaxConcurrentProbes),
		Capabilities:  []string{wireCapabilityV1},
	}
	if err := writeFrame(st, wireTypeHelloAck, ack); err != nil {
		return
	}

	st.SetDeadline(now.Add(p.cfg.HandshakeTimeout + p.cfg.DialTimeout + p.cfg.ResultHoldTimeout))
	typ, payload, err = readFrame(br)
	if err != nil || typ != wireTypeRequest {
		return
	}
	req, err := decodePayload[wireProbeRequest](payload)
	if err != nil {
		p.rejectRequest(st, "", serverNonce, ppnet.ReachabilityErrInvalidRequest, 0, "rejected")
		return
	}
	if len(req.Nonce) == 0 || !bytesEqual(req.Nonce, serverNonce) {
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrInvalidRequest, 0, "rejected")
		return
	}
	if err := ppcrypto.VerifyDomainSignature(cert, signatureDomain,
		requestSignaturePayload(hello.ClientNonce, serverNonce, req.Targets), req.Signature); err != nil {
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrInvalidRequest, 0, "rejected")
		return
	}

	observedIP, ok := ipv4FromMultiaddr(st.Conn().RemoteMultiaddr())
	if !ok {
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrPrivatePath, 0, "rejected")
		return
	}
	targets, code := p.validateTargets(req.Targets, observedIP)
	if code != "" {
		p.rejectRequest(st, req.RequestID, serverNonce, code, 0, "rejected")
		return
	}
	allowed, retry := p.allow(remote)
	if !allowed {
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrProberRateLimited, retry, "rate_limited")
		return
	}

	dialer, err := p.cfg.DialerFactory()
	if err != nil {
		p.svc.recordProberRequest("rejected")
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrProberUnavailable, 0, "rejected")
		return
	}
	defer func() { _ = dialer.Close() }()

	timeout := time.Duration(req.TimeoutMS) * time.Millisecond
	if timeout <= 0 || timeout > p.cfg.Timeout {
		timeout = p.cfg.Timeout
	}
	deadline := time.Now().Add(timeout)
	results := make([]wireTargetResult, 0, len(targets))
	for _, target := range targets {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			results = append(results, wireTargetResult{
				Kind: target.kind, IP: target.ip.String(), Port: uint32(target.port),
				State: string(ppnet.ReachabilityTargetTimeout), ErrorCode: ppnet.ReachabilityErrDialTimeout,
			})
			continue
		}
		dialCtx, cancel := context.WithTimeout(context.Background(), minDuration(remaining, p.cfg.DialTimeout))
		var res ProbeDialResult
		switch target.transport {
		case ppnet.ReachabilityTransportPublicBTTCP:
			res = dialer.DialTCP(dialCtx, target.ip, target.port)
		default:
			res = dialer.DialLibp2p(dialCtx, target.ip, target.port, target.transport, remote)
		}
		cancel()
		results = append(results, wireTargetResult{
			Kind:        target.kind,
			IP:          target.ip.String(),
			Port:        uint32(target.port),
			State:       string(res.State),
			LatencyMS:   uint64(maxDuration(res.Latency).Milliseconds()),
			ErrorCode:   res.ErrorCode,
			ProbePeerID: res.ProbePeerID,
			SourcePort:  uint32(res.SourcePort),
		})
	}
	p.svc.recordProberRequest("served")

	probePeerID := ""
	for _, result := range results {
		if result.ProbePeerID != "" {
			probePeerID = result.ProbePeerID
			break
		}
	}
	out := wireProbeResult{
		RequestID: req.RequestID,
		Nonce:     serverNonce,
		Targets:   results,
		ElapsedMS: time.Since(now).Milliseconds(),
	}
	sig, err := p.svc.identity.SignDomain(signatureDomain,
		resultSignaturePayload(hello.ClientNonce, serverNonce, probePeerID, results))
	if err != nil {
		p.rejectRequest(st, req.RequestID, serverNonce, ppnet.ReachabilityErrInternal, 0, "rejected")
		return
	}
	out.Signature = sig
	if err := writeFrame(st, wireTypeResult, out); err != nil {
		return
	}
	// Hold the ephemeral connections until the requester has corroborated the
	// inbound effect locally, then let the deferred Close tear everything down.
	st.SetDeadline(time.Now().Add(p.cfg.ResultHoldTimeout))
	_, _, _ = readFrame(br)
}

func (p *prober) rejectRequest(st network.Stream, requestID string, nonce []byte, code string, retry time.Duration, result string) {
	if result == "" {
		result = "rejected"
	}
	p.svc.recordProberRequest(result)
	_ = st.SetDeadline(time.Now().Add(time.Second))
	_ = writeFrame(st, wireTypeResult, wireProbeResult{
		RequestID:    requestID,
		Nonce:        nonce,
		ErrorCode:    code,
		RetryAfterMS: maxDuration(retry).Milliseconds(),
	})
}

type validatedTarget struct {
	kind      string
	ip        netip.Addr
	port      uint16
	transport ppnet.ReachabilityTestTransport
}

func (p *prober) validateTargets(raw []wireTarget, observedIP netip.Addr) ([]validatedTarget, string) {
	if len(raw) == 0 || len(raw) > maxTargets {
		return nil, ppnet.ReachabilityErrInvalidRequest
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]validatedTarget, 0, len(raw))
	for _, t := range raw {
		transport, ok := transportForKind(t.Kind)
		if !ok {
			return nil, ppnet.ReachabilityErrInvalidRequest
		}
		if _, dup := seen[t.Kind]; dup {
			return nil, ppnet.ReachabilityErrInvalidRequest
		}
		seen[t.Kind] = struct{}{}
		ip, err := netip.ParseAddr(strings.TrimSpace(t.IP))
		if err != nil || !ip.Is4() {
			return nil, ppnet.ReachabilityErrInvalidRequest
		}
		ip = ip.Unmap()
		if t.Port < ppnet.MinReachabilityProbePort || t.Port > ppnet.MaxReachabilityProbePort {
			return nil, ppnet.ReachabilityErrInvalidRequest
		}
		// The only address a prober may dial is the requester's own observed
		// source address on this connection; this is what makes third-party
		// scanning impossible.
		if ip != observedIP {
			return nil, ppnet.ReachabilityErrTargetIPMismatch
		}
		if !p.cfg.AllowNonGlobalForTests {
			global, _ := ppnet.ClassifyExternalIP(ip)
			if !global {
				return nil, ppnet.ReachabilityErrTargetIPMismatch
			}
		}
		out = append(out, validatedTarget{kind: t.Kind, ip: ip, port: uint16(t.Port), transport: transport})
	}
	return out, ""
}

func transportForKind(kind string) (ppnet.ReachabilityTestTransport, bool) {
	switch ppnet.ReachabilityTestTransport(kind) {
	case ppnet.ReachabilityTransportLibp2pTCP:
		return ppnet.ReachabilityTransportLibp2pTCP, true
	case ppnet.ReachabilityTransportLibp2pQUIC:
		return ppnet.ReachabilityTransportLibp2pQUIC, true
	case ppnet.ReachabilityTransportPublicBTTCP:
		return ppnet.ReachabilityTransportPublicBTTCP, true
	default:
		return "", false
	}
}

func isCircuitAddr(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	for _, comp := range addr {
		if comp.Protocol().Code == ma.P_CIRCUIT {
			return true
		}
	}
	return false
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func maxDuration(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mustMarshalCertificate(id *ppcrypto.Identity) []byte {
	if id == nil {
		return nil
	}
	raw, err := proto.Marshal(id.DeviceCertificate())
	if err != nil {
		return nil
	}
	return raw
}

// --- default prober dialer -------------------------------------------------

func newEphemeralDialerFactory(_ *control.Host, dialTimeout time.Duration) ProbeDialerFactory {
	return func() (ProbeDialer, error) {
		return &ephemeralDialer{dialTimeout: dialTimeout}, nil
	}
}

// ephemeralDialer creates a fresh, listener-less libp2p host for one request.
// It has no relay, no AutoNAT and no existing connections, so a dial success
// cannot be a reused or relayed path to the requester.
type ephemeralDialer struct {
	dialTimeout time.Duration
	host        host.Host
	tcpConns    []net.Conn
}

func (d *ephemeralDialer) ensureHost() error {
	if d.host != nil {
		return nil
	}
	key, _, err := libp2pcrypto.GenerateEd25519Key(rand.Reader)
	if err != nil {
		return fmt.Errorf("generate probe key: %w", err)
	}
	h, err := libp2p.New(
		libp2p.Identity(key),
		libp2p.NoListenAddrs,
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.Transport(libp2pquic.NewTransport),
	)
	if err != nil {
		return fmt.Errorf("create probe host: %w", err)
	}
	d.host = h
	return nil
}

func (d *ephemeralDialer) DialLibp2p(ctx context.Context, ip netip.Addr, port uint16, transport ppnet.ReachabilityTestTransport, requester peer.ID) ProbeDialResult {
	if err := d.ensureHost(); err != nil {
		return ProbeDialResult{State: ppnet.ReachabilityTargetUnsupported, ErrorCode: ppnet.ReachabilityErrProberUnavailable}
	}
	var baseStr string
	switch transport {
	case ppnet.ReachabilityTransportLibp2pTCP:
		baseStr = fmt.Sprintf("/ip4/%s/tcp/%d", ip, port)
	case ppnet.ReachabilityTransportLibp2pQUIC:
		baseStr = fmt.Sprintf("/ip4/%s/udp/%d/quic-v1", ip, port)
	default:
		return ProbeDialResult{State: ppnet.ReachabilityTargetUnsupported, ErrorCode: ppnet.ReachabilityErrUnsupportedTransport}
	}
	base, err := ma.NewMultiaddr(baseStr)
	if err != nil {
		return ProbeDialResult{State: ppnet.ReachabilityTargetUnsupported, ErrorCode: ppnet.ReachabilityErrInvalidRequest}
	}
	dialCtx, cancel := context.WithTimeout(ctx, d.dialTimeout)
	defer cancel()
	started := time.Now()
	err = d.host.Connect(dialCtx, peer.AddrInfo{ID: requester, Addrs: []ma.Multiaddr{base}})
	latency := time.Since(started)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ProbeDialResult{State: ppnet.ReachabilityTargetTimeout, Latency: latency, ErrorCode: ppnet.ReachabilityErrDialTimeout}
		}
		return ProbeDialResult{State: ppnet.ReachabilityTargetClosed, Latency: latency, ErrorCode: ppnet.ReachabilityErrDialRefused}
	}
	for _, conn := range d.host.Network().ConnsToPeer(requester) {
		if conn == nil || conn.Stat().Limited {
			continue
		}
		if !multiaddrsEqual(conn.RemoteMultiaddr(), base) {
			continue
		}
		return ProbeDialResult{
			State:       ppnet.ReachabilityTargetOpen,
			Latency:     latency,
			ProbePeerID: d.host.ID().String(),
		}
	}
	return ProbeDialResult{State: ppnet.ReachabilityTargetClosed, Latency: latency, ErrorCode: ppnet.ReachabilityErrAddressMismatch}
}

func (d *ephemeralDialer) DialTCP(ctx context.Context, ip netip.Addr, port uint16) ProbeDialResult {
	dialCtx, cancel := context.WithTimeout(ctx, d.dialTimeout)
	defer cancel()
	started := time.Now()
	dialer := net.Dialer{Timeout: d.dialTimeout}
	conn, err := dialer.DialContext(dialCtx, "tcp4", net.JoinHostPort(ip.String(), fmt.Sprintf("%d", port)))
	latency := time.Since(started)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ProbeDialResult{State: ppnet.ReachabilityTargetTimeout, Latency: latency, ErrorCode: ppnet.ReachabilityErrDialTimeout}
		}
		return ProbeDialResult{State: ppnet.ReachabilityTargetClosed, Latency: latency, ErrorCode: ppnet.ReachabilityErrDialRefused}
	}
	d.tcpConns = append(d.tcpConns, conn)
	var sourcePort uint16
	if tcp, ok := conn.LocalAddr().(*net.TCPAddr); ok && tcp != nil && tcp.Port > 0 {
		sourcePort = uint16(tcp.Port)
	}
	return ProbeDialResult{State: ppnet.ReachabilityTargetOpen, Latency: latency, SourcePort: sourcePort}
}

func (d *ephemeralDialer) Close() error {
	for _, conn := range d.tcpConns {
		_ = conn.Close()
	}
	d.tcpConns = nil
	if d.host != nil {
		err := d.host.Close()
		d.host = nil
		return err
	}
	return nil
}

// multiaddrsEqual compares two multiaddrs after stripping identity/sni
// components that are not transport-level addresses.
func multiaddrsEqual(a, b ma.Multiaddr) bool {
	na, okA := stripDialIdentity(a)
	nb, okB := stripDialIdentity(b)
	if !okA || !okB {
		return false
	}
	return na.Equal(nb)
}

func stripDialIdentity(addr ma.Multiaddr) (ma.Multiaddr, bool) {
	if addr == nil {
		return nil, false
	}
	for {
		comps := addr
		if len(comps) == 0 {
			return nil, false
		}
		code := comps[len(comps)-1].Protocol().Code
		if code != ma.P_P2P && code != ma.P_CERTHASH && code != ma.P_SNI {
			return comps, true
		}
		addr = comps[:len(comps)-1]
	}
}
