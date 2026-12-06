package network

import (
	"net/netip"
	"sort"
	"strings"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Milestone 16.1: port-mapping reachability self-test model.
//
// This file is deliberately free of libp2p, HTTP and data-plane imports: it
// owns the vocabulary, the eligibility policy, the deterministic endpoint
// selection and the verdict aggregation. The host-bound requester/prober live
// in internal/reach, and the public BitTorrent accept trace lives in
// internal/data.
//
// The probe never creates, renews or deletes a port mapping: it only reads a
// snapshot produced by the single M16 supervisor. This is the "no second
// authority" invariant documented in CORE_M16.1_REACHABILITY_PROBE_PLAN.md.

// ReachabilityTestTransport identifies one public endpoint family that can be
// actively tested. Wire values are stable strings.
type ReachabilityTestTransport string

const (
	ReachabilityTransportLibp2pTCP   ReachabilityTestTransport = "libp2p_tcp"
	ReachabilityTransportLibp2pQUIC  ReachabilityTestTransport = "libp2p_quic"
	ReachabilityTransportPublicBTTCP ReachabilityTestTransport = "public_bt_tcp"
)

// ReachabilityTestVerdict is the top-level answer of one run.
type ReachabilityTestVerdict string

const (
	ReachabilityVerdictOpen        ReachabilityTestVerdict = "open"
	ReachabilityVerdictClosed      ReachabilityTestVerdict = "closed"
	ReachabilityVerdictCGNAT       ReachabilityTestVerdict = "cgnat"
	ReachabilityVerdictTimeout     ReachabilityTestVerdict = "timeout"
	ReachabilityVerdictNoPeer      ReachabilityTestVerdict = "no_peer"
	ReachabilityVerdictCooldown    ReachabilityTestVerdict = "cooldown"
	ReachabilityVerdictDisabled    ReachabilityTestVerdict = "disabled"
	ReachabilityVerdictNoMapping   ReachabilityTestVerdict = "no_mapping"
	ReachabilityVerdictUnsupported ReachabilityTestVerdict = "unsupported"
)

// ReachabilityTargetState is the per-endpoint outcome.
type ReachabilityTargetState string

const (
	ReachabilityTargetOpen        ReachabilityTargetState = "open"
	ReachabilityTargetClosed      ReachabilityTargetState = "closed"
	ReachabilityTargetTimeout     ReachabilityTargetState = "timeout"
	ReachabilityTargetUnsupported ReachabilityTargetState = "unsupported"
)

// ReachabilityEvidence records how a successful endpoint was proven.
type ReachabilityEvidence string

const (
	ReachabilityEvidenceLibp2pHandshake        ReachabilityEvidence = "libp2p_handshake"
	ReachabilityEvidenceTCPConnect             ReachabilityEvidence = "tcp_connect"
	ReachabilityEvidenceTCPConnectCorroborated ReachabilityEvidence = "tcp_connect_accepted"
	ReachabilityEvidenceNone                   ReachabilityEvidence = "none"
)

// Category-only error vocabulary (see the plan §6.3). The client switches on
// these values for copy selection; unknown values must fall back to the
// verdict's generic copy.
const (
	ReachabilityErrDisabledOff           = "disabled_off"
	ReachabilityErrDisabledNAT           = "disabled_nat"
	ReachabilityErrDisabledForcedPrivate = "disabled_forced_private"
	ReachabilityErrCGNATExternalIP       = "cgnat_external_ip"
	ReachabilityErrExternalIPMissing     = "external_ip_missing"
	ReachabilityErrExternalIPNotGlobal   = "external_ip_not_global"
	ReachabilityErrNoActiveMapping       = "no_active_mapping"
	ReachabilityErrMappingError          = "mapping_error"
	ReachabilityErrCooldown              = "cooldown"
	ReachabilityErrInProgress            = "in_progress"
	ReachabilityErrNoAuthenticatedPeer   = "no_authenticated_peer"
	ReachabilityErrProberUnavailable     = "prober_unavailable"
	ReachabilityErrProberRateLimited     = "prober_rate_limited"
	ReachabilityErrProberRejected        = "prober_rejected"
	ReachabilityErrRelayNotAllowed       = "relay_not_allowed"
	ReachabilityErrTargetIPMismatch      = "target_ip_mismatch"
	ReachabilityErrPrivatePath           = "private_path"
	ReachabilityErrInvalidRequest        = "invalid_request"
	ReachabilityErrDialRefused           = "dial_refused"
	ReachabilityErrDialTimeout           = "dial_timeout"
	ReachabilityErrAddressMismatch       = "address_mismatch"
	ReachabilityErrIdentityMismatch      = "identity_mismatch"
	ReachabilityErrCorroborationFailed   = "corroboration_failed"
	ReachabilityErrAcceptNotObserved     = "accept_not_observed"
	ReachabilityErrBTListenerUntraced    = "bt_listener_untraced"
	ReachabilityErrUnsupportedTransport  = "unsupported_transport"
	ReachabilityErrInternal              = "internal_error"
)

// Remediation keys are stable selectors for client-owned localized copy.
const (
	ReachabilityRemediationNone           = "none"
	ReachabilityRemediationEnableUPnP     = "enable_upnp_natpmp"
	ReachabilityRemediationRestartRouter  = "restart_router"
	ReachabilityRemediationManualForward  = "manual_forward"
	ReachabilityRemediationRouterIdentity = "router_identity"
	ReachabilityRemediationPortConflict   = "port_conflict"
	ReachabilityRemediationCGNAT          = "cgnat"
	ReachabilityRemediationConnectPeer    = "connect_peer"
	ReachabilityRemediationRetryLater     = "retry_later"
	ReachabilityRemediationEnableNAT      = "enable_nat"
	ReachabilityRemediationForcedPrivate  = "forced_private"
	ReachabilityRemediationEnableMapping  = "enable_mapping"
	ReachabilityRemediationUnsupported    = "unsupported_config"
)

// Reachability test policy constants (no new TOML keys in M16.1). Tests may
// compress these through reach.Config.
const (
	DefaultReachabilityCooldown = 60 * time.Second
	DefaultReachabilityTimeout  = 15 * time.Second
	MinReachabilityTimeout      = 1 * time.Second
	MaxReachabilityTimeout      = 15 * time.Second
	MaxReachabilityTargets      = 4
	ReachabilityResultTTL       = 300 * time.Second
	MinReachabilityProbePort    = 1024
	MaxReachabilityProbePort    = 65535
)

// ReachabilityEndpoint is one mapped endpoint eligible for an active test.
type ReachabilityEndpoint struct {
	Transport    ReachabilityTestTransport
	Purpose      string
	InternalPort uint16
	ExternalPort uint16
	ExternalIP   netip.Addr
	MappingState PortMappingEntryState
}

// ReachabilityTargetResult is the outcome for one endpoint.
type ReachabilityTargetResult struct {
	Endpoint  ReachabilityEndpoint
	State     ReachabilityTargetState
	Evidence  ReachabilityEvidence
	Latency   time.Duration
	ErrorCode string
}

// ReachabilityTestResult is the immutable result of one run. It is kept in
// memory for ReachabilityResultTTL and mirrored into diagnostics.
type ReachabilityTestResult struct {
	Verdict          ReachabilityTestVerdict
	Targets          []ReachabilityTargetResult
	ExternalIP       netip.Addr
	TestedAt         time.Time
	ValidUntil       time.Time
	Elapsed          time.Duration
	ProberPeerID     string
	ErrorCode        string
	RemediationKey   string
	RetryAfter       time.Duration
	MappingState     PortMappingState
	TargetsTruncated bool
}

// Stale reports whether the evidence is older than its validity window.
func (r *ReachabilityTestResult) Stale(now time.Time) bool {
	if r == nil || r.ValidUntil.IsZero() {
		return false
	}
	return !now.Before(r.ValidUntil)
}

// ReachabilityPlan is the deterministic outcome of gating/selection, before any
// peer is contacted. A non-empty Verdict means the run stops there.
type ReachabilityPlan struct {
	Verdict      ReachabilityTestVerdict
	ErrorCode    string
	MappingState PortMappingState
	Endpoints    []ReachabilityEndpoint
	Requested    []ReachabilityTestTransport
	Missing      []ReachabilityTestTransport
	Truncated    bool
}

// ReachabilityPolicy carries test-only relaxations of the production
// eligibility rules. The zero value is the production policy: only globally
// routable IPv4 external endpoints are testable. AllowNonGlobalForTests is
// used exclusively by hermetic loopback tests and is never wired from config.
type ReachabilityPolicy struct {
	AllowNonGlobalForTests bool
}

// NormalizeReachabilityTransports validates and deduplicates the requested
// transports while preserving first-seen order. An empty request means "all
// currently mapped transports with a supported evidence path".
func NormalizeReachabilityTransports(req []ReachabilityTestTransport) ([]ReachabilityTestTransport, error) {
	if len(req) == 0 {
		return nil, nil
	}
	seen := make(map[ReachabilityTestTransport]struct{}, len(req))
	out := make([]ReachabilityTestTransport, 0, len(req))
	for _, t := range req {
		switch t {
		case ReachabilityTransportLibp2pTCP, ReachabilityTransportLibp2pQUIC, ReachabilityTransportPublicBTTCP:
		default:
			return nil, &ReachabilityRequestError{Reason: "unsupported transport"}
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out, nil
}

// ReachabilityRequestError marks an invalid request (gRPC InvalidArgument).
type ReachabilityRequestError struct {
	Reason string
}

func (e *ReachabilityRequestError) Error() string { return "reachability request: " + e.Reason }

// ClampReachabilityTimeout applies the request timeout policy.
func ClampReachabilityTimeout(requested time.Duration) time.Duration {
	if requested <= 0 {
		return DefaultReachabilityTimeout
	}
	if requested < MinReachabilityTimeout {
		return MinReachabilityTimeout
	}
	if requested > MaxReachabilityTimeout {
		return MaxReachabilityTimeout
	}
	return requested
}

func reachabilityTransportForMapping(m PortMapping) (ReachabilityTestTransport, bool) {
	switch {
	case m.Target.Plane == MappingPlaneLibp2p && m.Target.Transport == MappingTransportTCP:
		return ReachabilityTransportLibp2pTCP, true
	case m.Target.Plane == MappingPlaneLibp2p && m.Target.Transport == MappingTransportUDP:
		return ReachabilityTransportLibp2pQUIC, true
	case m.Target.Plane == MappingPlanePublicBT && m.Target.Transport == MappingTransportTCP:
		return ReachabilityTransportPublicBTTCP, true
	default:
		return "", false
	}
}

func reachabilityPurpose(m MappingPlane) string {
	if m == MappingPlanePublicBT {
		return string(MappingPlanePublicBT)
	}
	return string(MappingPlaneLibp2p)
}

// PlanReachabilityTest applies the M16.1 gate and the deterministic endpoint
// selection to a supervisor snapshot. It performs no I/O.
//
// Precedence: disabled > cgnat > no_mapping > invalid/missing external IP.
// Cooldown and peer selection are host-bound and live in internal/reach; they
// run only after this plan yields no verdict.
func PlanReachabilityTest(snapshot PortMappingSnapshot, requested []ReachabilityTestTransport, now time.Time) ReachabilityPlan {
	return PlanReachabilityTestWithPolicy(snapshot, requested, now, ReachabilityPolicy{})
}

// PlanReachabilityTestWithPolicy is PlanReachabilityTest with an explicit
// policy (the test seam). Production callers use PlanReachabilityTest.
func PlanReachabilityTestWithPolicy(snapshot PortMappingSnapshot, requested []ReachabilityTestTransport, now time.Time, policy ReachabilityPolicy) ReachabilityPlan {
	if snapshot.DisabledReason != PortMappingDisabledNone {
		code := ReachabilityErrDisabledOff
		switch snapshot.DisabledReason {
		case PortMappingDisabledNATDisabled:
			code = ReachabilityErrDisabledNAT
		case PortMappingDisabledForcedPrivate:
			code = ReachabilityErrDisabledForcedPrivate
		}
		return ReachabilityPlan{Verdict: ReachabilityVerdictDisabled, ErrorCode: code, MappingState: snapshot.State}
	}

	// The gateway-reported WAN address gates before any router/peer traffic.
	// A private/CGNAT WAN address cannot be fixed by a mapping, so the probe
	// must never waste a prober dial on it (plan §7 step 4).
	if snapshot.CGNATSuspected && !policy.AllowNonGlobalForTests {
		return ReachabilityPlan{Verdict: ReachabilityVerdictCGNAT, ErrorCode: ReachabilityErrCGNATExternalIP, MappingState: snapshot.State}
	}
	if snapshot.ExternalIP.IsValid() && !policy.AllowNonGlobalForTests {
		if global, cgnat := ClassifyExternalIP(snapshot.ExternalIP); cgnat {
			return ReachabilityPlan{Verdict: ReachabilityVerdictCGNAT, ErrorCode: ReachabilityErrCGNATExternalIP, MappingState: snapshot.State}
		} else if !global {
			return ReachabilityPlan{Verdict: ReachabilityVerdictUnsupported, ErrorCode: ReachabilityErrExternalIPNotGlobal, MappingState: snapshot.State}
		}
	}

	plan := ReachabilityPlan{
		MappingState: snapshot.State,
		Requested:    append([]ReachabilityTestTransport(nil), requested...),
	}

	// Collect active, lease-valid mappings in the supervisor's deterministic
	// order (the snapshot is already sorted: libp2p, TCP before UDP, port asc).
	requestedSet := make(map[ReachabilityTestTransport]struct{}, len(requested))
	for _, t := range requested {
		requestedSet[t] = struct{}{}
	}
	seenRequested := make(map[ReachabilityTestTransport]bool, len(requested))
	var candidates []ReachabilityEndpoint
	for _, m := range snapshot.Mappings {
		if m.State != PortMappingEntryActive {
			continue
		}
		if !m.LeaseExpiresAt.IsZero() && !m.LeaseExpiresAt.After(now) {
			continue
		}
		transport, ok := reachabilityTransportForMapping(m)
		if !ok {
			continue
		}
		if len(requestedSet) > 0 {
			if _, want := requestedSet[transport]; !want {
				continue
			}
			seenRequested[transport] = true
		}
		externalIP := m.ExternalIP
		if !externalIP.IsValid() {
			externalIP = snapshot.ExternalIP
		}
		candidates = append(candidates, ReachabilityEndpoint{
			Transport:    transport,
			Purpose:      reachabilityPurpose(m.Target.Plane),
			InternalPort: m.Target.InternalPort,
			ExternalPort: m.ExternalPort,
			ExternalIP:   externalIP.Unmap(),
			MappingState: m.State,
		})
	}

	for _, t := range requested {
		if !seenRequested[t] {
			plan.Missing = append(plan.Missing, t)
		}
	}
	if len(plan.Missing) > 0 {
		plan.Verdict = ReachabilityVerdictNoMapping
		plan.ErrorCode = ReachabilityErrNoActiveMapping
		return plan
	}
	if len(candidates) == 0 {
		plan.Verdict = ReachabilityVerdictNoMapping
		switch {
		case snapshot.State == PortMappingStateError, snapshot.LastError != "" && snapshot.LastError != "no_mappable_listeners":
			plan.ErrorCode = ReachabilityErrMappingError
		default:
			plan.ErrorCode = ReachabilityErrNoActiveMapping
		}
		return plan
	}

	// External-address eligibility. This runs before any peer is contacted.
	for _, ep := range candidates {
		if !ep.ExternalIP.IsValid() {
			plan.Verdict = ReachabilityVerdictUnsupported
			plan.ErrorCode = ReachabilityErrExternalIPMissing
			return plan
		}
		if policy.AllowNonGlobalForTests {
			continue
		}
		global, cgnat := ClassifyExternalIP(ep.ExternalIP)
		if cgnat {
			plan.Verdict = ReachabilityVerdictCGNAT
			plan.ErrorCode = ReachabilityErrCGNATExternalIP
			return plan
		}
		if !global {
			plan.Verdict = ReachabilityVerdictUnsupported
			plan.ErrorCode = ReachabilityErrExternalIPNotGlobal
			return plan
		}
	}

	if len(candidates) > MaxReachabilityTargets {
		candidates = candidates[:MaxReachabilityTargets]
		plan.Truncated = true
	}
	plan.Endpoints = candidates
	return plan
}

// AggregateReachabilityVerdict applies the run-phase precedence:
// no testable target -> unsupported; any closed -> closed; any timeout ->
// timeout; any explicitly requested unsupported -> unsupported; else open.
func AggregateReachabilityVerdict(targets []ReachabilityTargetResult) (ReachabilityTestVerdict, string) {
	if len(targets) == 0 {
		return ReachabilityVerdictUnsupported, ReachabilityErrUnsupportedTransport
	}
	anyOpen := false
	for _, t := range targets {
		switch t.State {
		case ReachabilityTargetClosed:
			return ReachabilityVerdictClosed, firstNonEmpty(t.ErrorCode, ReachabilityErrDialRefused)
		case ReachabilityTargetOpen:
			anyOpen = true
		}
	}
	for _, t := range targets {
		if t.State == ReachabilityTargetTimeout {
			return ReachabilityVerdictTimeout, firstNonEmpty(t.ErrorCode, ReachabilityErrDialTimeout)
		}
	}
	for _, t := range targets {
		if t.State == ReachabilityTargetUnsupported {
			return ReachabilityVerdictUnsupported, firstNonEmpty(t.ErrorCode, ReachabilityErrUnsupportedTransport)
		}
	}
	if anyOpen {
		return ReachabilityVerdictOpen, ""
	}
	return ReachabilityVerdictUnsupported, ReachabilityErrUnsupportedTransport
}

// RemediationKey maps a verdict/error pair to the stable client copy selector.
func RemediationKey(verdict ReachabilityTestVerdict, code string) string {
	switch verdict {
	case ReachabilityVerdictOpen:
		return ReachabilityRemediationNone
	case ReachabilityVerdictCGNAT:
		return ReachabilityRemediationCGNAT
	case ReachabilityVerdictTimeout:
		return ReachabilityRemediationEnableUPnP
	case ReachabilityVerdictNoPeer:
		return ReachabilityRemediationConnectPeer
	case ReachabilityVerdictCooldown:
		return ReachabilityRemediationRetryLater
	case ReachabilityVerdictDisabled:
		if code == ReachabilityErrDisabledForcedPrivate {
			return ReachabilityRemediationForcedPrivate
		}
		return ReachabilityRemediationEnableNAT
	case ReachabilityVerdictNoMapping:
		return ReachabilityRemediationEnableMapping
	case ReachabilityVerdictUnsupported:
		return ReachabilityRemediationUnsupported
	case ReachabilityVerdictClosed:
		switch code {
		case ReachabilityErrIdentityMismatch, ReachabilityErrAddressMismatch:
			return ReachabilityRemediationRouterIdentity
		case ReachabilityErrAcceptNotObserved:
			return ReachabilityRemediationPortConflict
		default:
			return ReachabilityRemediationEnableUPnP
		}
	default:
		return ReachabilityRemediationNone
	}
}

// TargetPortRangeValid reports whether a prober may dial port.
func TargetPortRangeValid(port uint16) bool {
	return port >= MinReachabilityProbePort && port <= MaxReachabilityProbePort
}

// SortReachabilityTargets orders rows deterministically for wire and RPC output.
func SortReachabilityTargets(targets []ReachabilityTargetResult) {
	sort.SliceStable(targets, func(i, j int) bool {
		a, b := targets[i].Endpoint, targets[j].Endpoint
		if a.Transport != b.Transport {
			return a.Transport < b.Transport
		}
		return a.ExternalPort < b.ExternalPort
	})
}

// ShortReachabilityPeerID returns the 8-character display form used by
// diagnostics.
func ShortReachabilityPeerID(pid string) string {
	pid = strings.TrimSpace(pid)
	if len(pid) <= 8 {
		return pid
	}
	return pid[:8]
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// --- proto conversions -----------------------------------------------------

// ReachabilityTransportToProto maps a transport to its wire enum.
func ReachabilityTransportToProto(t ReachabilityTestTransport) pbv1.PortReachabilityTransport {
	switch t {
	case ReachabilityTransportLibp2pTCP:
		return pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_TCP
	case ReachabilityTransportLibp2pQUIC:
		return pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_QUIC
	case ReachabilityTransportPublicBTTCP:
		return pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_PUBLIC_BT_TCP
	default:
		return pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_UNSPECIFIED
	}
}

// ReachabilityTransportFromProto maps a wire enum to the domain transport.
func ReachabilityTransportFromProto(t pbv1.PortReachabilityTransport) (ReachabilityTestTransport, bool) {
	switch t {
	case pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_TCP:
		return ReachabilityTransportLibp2pTCP, true
	case pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_LIBP2P_QUIC:
		return ReachabilityTransportLibp2pQUIC, true
	case pbv1.PortReachabilityTransport_PORT_REACHABILITY_TRANSPORT_PUBLIC_BT_TCP:
		return ReachabilityTransportPublicBTTCP, true
	default:
		return "", false
	}
}

// ReachabilityVerdictToProto maps a verdict to its wire enum.
func ReachabilityVerdictToProto(v ReachabilityTestVerdict) pbv1.PortReachabilityVerdict {
	switch v {
	case ReachabilityVerdictOpen:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_OPEN
	case ReachabilityVerdictClosed:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_CLOSED
	case ReachabilityVerdictCGNAT:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_CGNAT
	case ReachabilityVerdictTimeout:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_TIMEOUT
	case ReachabilityVerdictNoPeer:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_NO_PEER
	case ReachabilityVerdictCooldown:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_COOLDOWN
	case ReachabilityVerdictDisabled:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_DISABLED
	case ReachabilityVerdictNoMapping:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_NO_MAPPING
	case ReachabilityVerdictUnsupported:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_UNSUPPORTED
	default:
		return pbv1.PortReachabilityVerdict_PORT_REACHABILITY_VERDICT_UNSPECIFIED
	}
}

// ReachabilityTargetStateToProto maps a target state to its wire enum.
func ReachabilityTargetStateToProto(s ReachabilityTargetState) pbv1.PortReachabilityTargetState {
	switch s {
	case ReachabilityTargetOpen:
		return pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_OPEN
	case ReachabilityTargetClosed:
		return pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_CLOSED
	case ReachabilityTargetTimeout:
		return pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_TIMEOUT
	case ReachabilityTargetUnsupported:
		return pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_UNSUPPORTED
	default:
		return pbv1.PortReachabilityTargetState_PORT_REACHABILITY_TARGET_STATE_UNSPECIFIED
	}
}

// ReachabilityDurationBucketBounds are the fixed histogram bounds (seconds)
// for peerpolis_port_reachability_test_duration_seconds.
var ReachabilityDurationBucketBounds = []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15}

// ReachabilityMetrics is the bounded Prometheus-facing projection of the
// Milestone 16.1 self-test counters. Labels are limited to the fixed verdict
// and prober-result vocabularies; no port/IP/peer labels exist.
type ReachabilityMetrics struct {
	VerdictTotals        map[string]uint64
	ProberRequestTotals  map[string]uint64
	DurationCount        uint64
	DurationSumSeconds   float64
	DurationBucketCounts []uint64 // len == len(ReachabilityDurationBucketBounds)+1 (+Inf)
}
