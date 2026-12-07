package reach

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/netip"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"google.golang.org/protobuf/proto"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Request is one local RunPortReachabilityTest invocation.
type Request struct {
	Transports []ppnet.ReachabilityTestTransport
	Timeout    time.Duration
}

// RunTest executes one bounded self-test. Precondition verdicts (disabled,
// cgnat, no_mapping, cooldown, no_peer) are data, not errors; only malformed
// requests produce an error (gRPC InvalidArgument).
func (s *Service) RunTest(ctx context.Context, req Request) (*ppnet.ReachabilityTestResult, error) {
	if s == nil {
		return nil, errors.New("reach: service is nil")
	}
	transports, err := ppnet.NormalizeReachabilityTransports(req.Transports)
	if err != nil {
		return nil, err
	}
	timeout := ppnet.ClampReachabilityTimeout(req.Timeout)
	started := s.now()
	snapshot := s.portMapping.PortMappingSnapshot()
	plan := ppnet.PlanReachabilityTestWithPolicy(snapshot, transports, started, ppnet.ReachabilityPolicy{
		AllowNonGlobalForTests: s.cfg.AllowNonGlobalForTests,
	})
	if plan.Verdict != "" {
		res := s.preconditionResult(plan, started)
		s.recordMetrics(res.Verdict, res.Elapsed)
		return res, nil
	}

	// Single-flight and cooldown. A run only consumes the cooldown window when
	// it actually reaches a prober; no_peer never burns the user's retry slot.
	s.runMu.Lock()
	if s.running {
		s.runMu.Unlock()
		res := s.cooldownResult(plan, ppnet.ReachabilityErrInProgress, time.Second)
		s.recordMetrics(res.Verdict, res.Elapsed)
		return res, nil
	}
	if !s.lastAttempt.IsZero() {
		if remain := s.cfg.Cooldown - started.Sub(s.lastAttempt); remain > 0 {
			s.runMu.Unlock()
			res := s.cooldownResult(plan, ppnet.ReachabilityErrCooldown, remain)
			s.recordMetrics(res.Verdict, res.Elapsed)
			return res, nil
		}
	}
	s.running = true
	s.runMu.Unlock()
	defer func() {
		s.runMu.Lock()
		s.running = false
		s.runMu.Unlock()
	}()

	prober, ok := s.selectProber()
	if !ok {
		res := s.preconditionResult(ppnet.ReachabilityPlan{
			Verdict:      ppnet.ReachabilityVerdictNoPeer,
			ErrorCode:    ppnet.ReachabilityErrNoAuthenticatedPeer,
			MappingState: plan.MappingState,
			Endpoints:    plan.Endpoints,
			Truncated:    plan.Truncated,
		}, started)
		s.recordMetrics(res.Verdict, res.Elapsed)
		return res, nil
	}

	s.runMu.Lock()
	s.lastAttempt = started
	s.runMu.Unlock()

	result := s.execute(ctx, plan, prober, started, timeout)
	s.runMu.Lock()
	copied := *result
	copied.Targets = append([]ppnet.ReachabilityTargetResult(nil), result.Targets...)
	s.lastResult = &copied
	s.runMu.Unlock()
	s.recordMetrics(result.Verdict, result.Elapsed)
	return result, nil
}

func (s *Service) preconditionResult(plan ppnet.ReachabilityPlan, started time.Time) *ppnet.ReachabilityTestResult {
	return &ppnet.ReachabilityTestResult{
		Verdict:          plan.Verdict,
		ExternalIP:       firstEndpointIP(plan.Endpoints),
		TestedAt:         started,
		Elapsed:          s.now().Sub(started),
		ErrorCode:        plan.ErrorCode,
		RemediationKey:   ppnet.RemediationKey(plan.Verdict, plan.ErrorCode),
		MappingState:     plan.MappingState,
		TargetsTruncated: plan.Truncated,
	}
}

func (s *Service) cooldownResult(plan ppnet.ReachabilityPlan, code string, retry time.Duration) *ppnet.ReachabilityTestResult {
	now := s.now()
	return &ppnet.ReachabilityTestResult{
		Verdict:          ppnet.ReachabilityVerdictCooldown,
		ExternalIP:       firstEndpointIP(plan.Endpoints),
		TestedAt:         now,
		ErrorCode:        code,
		RemediationKey:   ppnet.RemediationKey(ppnet.ReachabilityVerdictCooldown, code),
		RetryAfter:       maxDuration(retry),
		MappingState:     plan.MappingState,
		TargetsTruncated: plan.Truncated,
	}
}

func (s *Service) execute(ctx context.Context, plan ppnet.ReachabilityPlan, prober proberCandidate, started time.Time, timeout time.Duration) *ppnet.ReachabilityTestResult {
	deadline := started.Add(timeout)
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	windowStart := s.now()
	results, probePeerID, err := s.runProbeStream(runCtx, prober.peerID, plan.Endpoints, timeout)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			targets := make([]ppnet.ReachabilityTargetResult, 0, len(plan.Endpoints))
			for _, ep := range plan.Endpoints {
				targets = append(targets, ppnet.ReachabilityTargetResult{
					Endpoint:  ep,
					State:     ppnet.ReachabilityTargetTimeout,
					Evidence:  ppnet.ReachabilityEvidenceNone,
					ErrorCode: ppnet.ReachabilityErrDialTimeout,
				})
			}
			return s.buildResult(plan, targets, ppnet.ReachabilityVerdictTimeout,
				ppnet.ReachabilityErrDialTimeout, prober.peerID, started)
		}
		var requestErr *resultRequestError
		if errors.As(err, &requestErr) {
			verdict := ppnet.ReachabilityVerdictUnsupported
			remediationCode := requestErr.code
			if requestErr.code == ppnet.ReachabilityErrProberRateLimited {
				now := s.now()
				return &ppnet.ReachabilityTestResult{
					Verdict:        ppnet.ReachabilityVerdictCooldown,
					ExternalIP:     firstEndpointIP(plan.Endpoints),
					TestedAt:       now,
					ErrorCode:      ppnet.ReachabilityErrProberRateLimited,
					RemediationKey: ppnet.RemediationKey(ppnet.ReachabilityVerdictCooldown, ppnet.ReachabilityErrProberRateLimited),
					RetryAfter:     maxDuration(requestErr.retryAfter),
					MappingState:   plan.MappingState,
					Elapsed:        now.Sub(started),
				}
			}
			return &ppnet.ReachabilityTestResult{
				Verdict:        verdict,
				ExternalIP:     firstEndpointIP(plan.Endpoints),
				TestedAt:       s.now(),
				Elapsed:        s.now().Sub(started),
				ErrorCode:      remediationCode,
				RemediationKey: ppnet.RemediationKey(verdict, remediationCode),
				MappingState:   plan.MappingState,
			}
		}
		s.logger.Debug("reachability self-test failed", "err", err)
		return &ppnet.ReachabilityTestResult{
			Verdict:        ppnet.ReachabilityVerdictUnsupported,
			ExternalIP:     firstEndpointIP(plan.Endpoints),
			TestedAt:       s.now(),
			Elapsed:        s.now().Sub(started),
			ErrorCode:      ppnet.ReachabilityErrProberUnavailable,
			RemediationKey: ppnet.RemediationKey(ppnet.ReachabilityVerdictUnsupported, ppnet.ReachabilityErrProberUnavailable),
			MappingState:   plan.MappingState,
		}
	}

	targets := s.corroborate(results, plan.Endpoints, windowStart, prober.peerID, prober.ip, probePeerID)
	verdict, code := ppnet.AggregateReachabilityVerdict(targets)
	return s.buildResult(plan, targets, verdict, code, prober.peerID, started)
}

func (s *Service) buildResult(plan ppnet.ReachabilityPlan, targets []ppnet.ReachabilityTargetResult, verdict ppnet.ReachabilityTestVerdict, code string, proberPID peer.ID, started time.Time) *ppnet.ReachabilityTestResult {
	now := s.now()
	ppnet.SortReachabilityTargets(targets)
	return &ppnet.ReachabilityTestResult{
		Verdict:          verdict,
		Targets:          targets,
		ExternalIP:       firstEndpointIP(plan.Endpoints),
		TestedAt:         started,
		ValidUntil:       started.Add(ppnet.ReachabilityResultTTL),
		Elapsed:          now.Sub(started),
		ProberPeerID:     proberPID.String(),
		ErrorCode:        code,
		RemediationKey:   ppnet.RemediationKey(verdict, code),
		MappingState:     plan.MappingState,
		TargetsTruncated: plan.Truncated,
	}
}

// resultRequestError marks a prober-level refusal that arrived after the
// request frame (rate limit, policy, invalid request).
type resultRequestError struct {
	code       string
	retryAfter time.Duration
}

func (e *resultRequestError) Error() string { return "reach prober refused request: " + e.code }

func (s *Service) runProbeStream(ctx context.Context, proberPID peer.ID, endpoints []ppnet.ReachabilityEndpoint, timeout time.Duration) ([]wireTargetResult, string, error) {
	stream, err := s.host.Raw().NewStream(ctx, proberPID, ProtocolID)
	if err != nil {
		return nil, "", fmt.Errorf("open reach stream: %w", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(s.now().Add(s.cfg.HandshakeTimeout + timeout))

	clientNonce, err := newNonce()
	if err != nil {
		return nil, "", err
	}
	hello := wireHello{
		Versions:    []uint32{protocolVersion},
		DeviceCert:  mustMarshalCertificate(s.identity),
		ClientNonce: clientNonce,
		IssuedAtMS:  s.now().UnixMilli(),
	}
	if err := writeFrame(stream, wireTypeHello, hello); err != nil {
		return nil, "", err
	}
	br := bufio.NewReader(stream)
	typ, payload, err := readFrame(br)
	if err != nil || typ != wireTypeHelloAck {
		return nil, "", fmt.Errorf("read reach hello_ack: %w", err)
	}
	ack, err := decodePayload[wireHelloAck](payload)
	if err != nil || len(ack.ServerNonce) == 0 || len(ack.DeviceCert) == 0 {
		return nil, "", errors.New("invalid reach hello_ack")
	}
	proberCert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(ack.DeviceCert, proberCert); err != nil {
		return nil, "", fmt.Errorf("decode prober certificate: %w", err)
	}
	if err := control.VerifyDeviceCertMatchesPeer(proberCert, proberPID, s.now()); err != nil {
		return nil, "", fmt.Errorf("verify prober certificate: %w", err)
	}

	requestID, err := newRequestID()
	if err != nil {
		return nil, "", err
	}
	targets := make([]wireTarget, 0, len(endpoints))
	for _, ep := range endpoints {
		targets = append(targets, wireTarget{
			Kind: string(ep.Transport),
			IP:   ep.ExternalIP.String(),
			Port: uint32(ep.ExternalPort),
		})
	}
	request := wireProbeRequest{
		RequestID: requestID,
		Nonce:     ack.ServerNonce,
		TimeoutMS: timeout.Milliseconds(),
		Targets:   targets,
	}
	sig, err := s.identity.SignDomain(signatureDomain, requestSignaturePayload(clientNonce, ack.ServerNonce, targets))
	if err != nil {
		return nil, "", err
	}
	request.Signature = sig
	if err := writeFrame(stream, wireTypeRequest, request); err != nil {
		return nil, "", err
	}

	_ = stream.SetDeadline(s.now().Add(timeout))
	typ, payload, err = readFrame(br)
	if err != nil || typ != wireTypeResult {
		return nil, "", fmt.Errorf("read reach result: %w", err)
	}
	result, err := decodePayload[wireProbeResult](payload)
	if err != nil {
		return nil, "", err
	}
	if result.ErrorCode != "" {
		return nil, "", &resultRequestError{code: result.ErrorCode, retryAfter: time.Duration(result.RetryAfterMS) * time.Millisecond}
	}
	if result.RequestID != requestID || !bytesEqual(result.Nonce, ack.ServerNonce) {
		return nil, "", errors.New("reach result does not match request")
	}
	probePeerID := ""
	for _, t := range result.Targets {
		if t.ProbePeerID != "" {
			probePeerID = t.ProbePeerID
			break
		}
	}
	if err := ppcrypto.VerifyDomainSignature(proberCert, signatureDomain,
		resultSignaturePayload(clientNonce, ack.ServerNonce, probePeerID, result.Targets), result.Signature); err != nil {
		return nil, "", fmt.Errorf("verify reach result signature: %w", err)
	}

	// Acknowledge so the prober can release its ephemeral host; failure to
	// deliver the ack is harmless because the prober has a hold deadline.
	ackFrame := wireProbeResultAck{RequestID: requestID, Nonce: ack.ServerNonce}
	for _, t := range result.Targets {
		ackFrame.Corroborated = append(ackFrame.Corroborated, wireCorroboration{Kind: t.Kind, State: t.State})
	}
	_ = stream.SetDeadline(s.now().Add(s.cfg.ResultHoldTimeout))
	_ = writeFrame(stream, wireTypeResultAck, ackFrame)
	return result.Targets, probePeerID, nil
}

// corroborate upgrades prober-reported success only when the requester observes
// the matching inbound effect locally.
func (s *Service) corroborate(results []wireTargetResult, endpoints []ppnet.ReachabilityEndpoint, windowStart time.Time, proberPID peer.ID, proberIP netip.Addr, probePeerID string) []ppnet.ReachabilityTargetResult {
	byKey := make(map[string]ppnet.ReachabilityEndpoint, len(endpoints))
	for _, ep := range endpoints {
		byKey[targetKey(string(ep.Transport), ep.ExternalIP, ep.ExternalPort)] = ep
	}
	out := make([]ppnet.ReachabilityTargetResult, 0, len(results))
	for _, r := range results {
		ip, err := netip.ParseAddr(r.IP)
		if err != nil {
			continue
		}
		ep, ok := byKey[targetKey(r.Kind, ip.Unmap(), uint16(r.Port))]
		if !ok {
			continue
		}
		state := ppnet.ReachabilityTargetState(r.State)
		result := ppnet.ReachabilityTargetResult{
			Endpoint:  ep,
			State:     state,
			Evidence:  ppnet.ReachabilityEvidenceNone,
			Latency:   time.Duration(r.LatencyMS) * time.Millisecond,
			ErrorCode: r.ErrorCode,
		}
		if state != ppnet.ReachabilityTargetOpen {
			out = append(out, result)
			continue
		}
		switch ep.Transport {
		case ppnet.ReachabilityTransportPublicBTTCP:
			if s.accepts == nil {
				result.State = ppnet.ReachabilityTargetUnsupported
				result.ErrorCode = ppnet.ReachabilityErrBTListenerUntraced
				out = append(out, result)
				continue
			}
			if s.matchBTAcceptWithin(proberIP, uint16(r.SourcePort), ep.InternalPort, windowStart, s.now().Add(s.cfg.CorroborationWindow)) {
				result.Evidence = ppnet.ReachabilityEvidenceTCPConnectCorroborated
			} else {
				result.State = ppnet.ReachabilityTargetClosed
				result.ErrorCode = ppnet.ReachabilityErrAcceptNotObserved
			}
		default:
			if probePeerID == "" {
				result.State = ppnet.ReachabilityTargetClosed
				result.ErrorCode = ppnet.ReachabilityErrCorroborationFailed
				break
			}
			probePID, perr := peer.Decode(probePeerID)
			if perr != nil || !s.matchInboundLibp2pConnWithin(probePID, ep, windowStart, s.now().Add(s.cfg.CorroborationWindow)) {
				result.State = ppnet.ReachabilityTargetClosed
				result.ErrorCode = ppnet.ReachabilityErrCorroborationFailed
				break
			}
			result.Evidence = ppnet.ReachabilityEvidenceLibp2pHandshake
		}
		out = append(out, result)
	}
	return out
}

func (s *Service) matchBTAccept(windowStart time.Time, proberIP netip.Addr, sourcePort, internalPort uint16) bool {
	if !proberIP.IsValid() || sourcePort == 0 {
		return false
	}
	for _, rec := range s.accepts.AcceptsSince(windowStart) {
		if rec.RemoteIP == proberIP && rec.RemotePort == sourcePort && rec.LocalPort == internalPort {
			return true
		}
	}
	return false
}

// matchBTAcceptWithin polls for the listener's accept record until the
// corroboration window expires, mirroring the libp2p path so a slow accept
// registration is not misread as a closed port.
func (s *Service) matchBTAcceptWithin(proberIP netip.Addr, sourcePort, internalPort uint16, windowStart, deadline time.Time) bool {
	for {
		if s.matchBTAccept(windowStart, proberIP, sourcePort, internalPort) {
			return true
		}
		if !s.now().Before(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// matchInboundLibp2pConnWithin bounds the corroboration race: the prober's
// Connect can return a few scheduler ticks before the requester's swarm
// registers the inbound connection, so poll briefly. It never widens the
// address/identity/port checks themselves.
func (s *Service) matchInboundLibp2pConnWithin(probePID peer.ID, ep ppnet.ReachabilityEndpoint, windowStart, deadline time.Time) bool {
	for {
		if s.matchInboundLibp2pConn(probePID, ep, windowStart) {
			return true
		}
		if !s.now().Before(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *Service) matchInboundLibp2pConn(probePID peer.ID, ep ppnet.ReachabilityEndpoint, windowStart time.Time) bool {
	// Accept-time evidence first: the connection may already be gone by the time
	// this runs (the prober releases its ephemeral host after reporting).
	s.connMu.Lock()
	for _, ev := range s.connEvents {
		if ev.peer == probePID && ev.localPort == ep.InternalPort && !ev.opened.Before(windowStart) {
			s.connMu.Unlock()
			return true
		}
	}
	s.connMu.Unlock()
	for _, conn := range s.host.Raw().Network().Conns() {
		if conn == nil || conn.Stat().Limited {
			continue
		}
		if conn.Stat().Direction != network.DirInbound {
			continue
		}
		if conn.RemotePeer() != probePID {
			continue
		}
		if conn.Stat().Opened.Before(windowStart) {
			continue
		}
		port, ok := portFromMultiaddr(conn.LocalMultiaddr())
		if !ok || port != ep.InternalPort {
			continue
		}
		if ep.Transport == ppnet.ReachabilityTransportLibp2pQUIC && !multiaddrHasProtocol(conn.LocalMultiaddr(), ma.P_QUIC_V1) {
			continue
		}
		if ep.Transport == ppnet.ReachabilityTransportLibp2pTCP && !multiaddrHasProtocol(conn.LocalMultiaddr(), ma.P_TCP) {
			continue
		}
		return true
	}
	return false
}

func targetKey(kind string, ip netip.Addr, port uint16) string {
	return fmt.Sprintf("%s|%s|%d", kind, ip.String(), port)
}

func firstEndpointIP(endpoints []ppnet.ReachabilityEndpoint) netip.Addr {
	if len(endpoints) == 0 {
		return netip.Addr{}
	}
	return endpoints[0].ExternalIP
}

func portFromMultiaddr(addr ma.Multiaddr) (uint16, bool) {
	if addr == nil {
		return 0, false
	}
	for _, comp := range addr {
		switch comp.Protocol().Code {
		case ma.P_TCP, ma.P_UDP:
			if len(comp.RawValue()) == 2 {
				return uint16(comp.RawValue()[0])<<8 | uint16(comp.RawValue()[1]), true
			}
		}
	}
	return 0, false
}

func multiaddrHasProtocol(addr ma.Multiaddr, code int) bool {
	if addr == nil {
		return false
	}
	for _, comp := range addr {
		if comp.Protocol().Code == code {
			return true
		}
	}
	return false
}
