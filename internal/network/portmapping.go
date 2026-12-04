package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"regexp"
	"strings"
	"time"
	"unicode"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// PortMappingMode is the configured NAT port-mapping strategy.
type PortMappingMode string

const (
	PortMappingModeAuto   PortMappingMode = "auto"
	PortMappingModeUPnP   PortMappingMode = "upnp"
	PortMappingModeNATPMP PortMappingMode = "natpmp"
	PortMappingModeOff    PortMappingMode = "off"
)

// DisabledReason explains why port mapping is disabled at runtime.
type DisabledReason string

const (
	PortMappingDisabledNone          DisabledReason = ""
	PortMappingDisabledOff           DisabledReason = "off"
	PortMappingDisabledNATDisabled   DisabledReason = "nat_disabled"
	PortMappingDisabledForcedPrivate DisabledReason = "forced_private"
)

// MappingPlane identifies which daemon listener plane a mapping belongs to.
type MappingPlane string

const (
	MappingPlaneLibp2p   MappingPlane = "libp2p"
	MappingPlanePublicBT MappingPlane = "public_bt"
)

// MappingTransport is the gateway transport protocol for a mapping.
type MappingTransport string

const (
	MappingTransportTCP MappingTransport = "tcp"
	MappingTransportUDP MappingTransport = "udp"
)

// PortMappingState is the supervisor-level mapping state.
type PortMappingState string

const (
	PortMappingStateUnknown     PortMappingState = "unknown"
	PortMappingStateDisabled    PortMappingState = "disabled"
	PortMappingStateDiscovering PortMappingState = "discovering"
	PortMappingStateActive      PortMappingState = "active"
	PortMappingStatePartial     PortMappingState = "partial"
	PortMappingStateUnavailable PortMappingState = "unavailable"
	PortMappingStateError       PortMappingState = "error"
)

// PortMappingEntryState is the per-mapping state.
type PortMappingEntryState string

const (
	PortMappingEntryUnknown  PortMappingEntryState = "unknown"
	PortMappingEntryPending  PortMappingEntryState = "pending"
	PortMappingEntryActive   PortMappingEntryState = "active"
	PortMappingEntryConflict PortMappingEntryState = "conflict"
	PortMappingEntryError    PortMappingEntryState = "error"
)

// InternetReachability is the conservative, evidence-based reachability verdict.
type InternetReachability string

const (
	InternetReachabilityUnknown          InternetReachability = "unknown"
	InternetReachabilityMappedUnverified InternetReachability = "mapped_unverified"
	InternetReachabilityReachableDirect  InternetReachability = "reachable_direct"
	InternetReachabilityRelayedOnly      InternetReachability = "relayed_only"
	InternetReachabilityCGNATSuspected   InternetReachability = "cgnat_suspected"
)

// PortMappingProtocol identifies the gateway protocol in use.
type PortMappingProtocol string

const (
	PortMappingProtocolUnspecified PortMappingProtocol = ""
	PortMappingProtocolUPnP        PortMappingProtocol = "upnp"
	PortMappingProtocolNATPMP      PortMappingProtocol = "natpmp"
)

// PortMappingDescription is the constant, non-identifying UPnP mapping description.
const PortMappingDescription = "PeerPolis"

// PortMappingTarget is one desired port mapping (listener-level, transport-level).
type PortMappingTarget struct {
	Plane        MappingPlane
	Transport    MappingTransport
	InternalPort uint16
	// InternalIP is the concrete local address to forward to. It is the zero
	// Addr for wildcard listeners, in which case the supervisor resolves the
	// default-route source address.
	InternalIP  netip.Addr
	Description string
}

// PortMapping is one established (or attempted) mapping.
type PortMapping struct {
	Target         PortMappingTarget
	Protocol       PortMappingProtocol
	ExternalPort   uint16
	ExternalIP     netip.Addr
	State          PortMappingEntryState
	LeaseExpiresAt time.Time
	CreatedAt      time.Time
	RenewedAt      time.Time
	UpdatedAt      time.Time
	Attempts       uint32
	LastError      string
}

// PortMappingSnapshot is a point-in-time, read-only mapping status snapshot.
type PortMappingSnapshot struct {
	Enabled        bool
	Mode           PortMappingMode
	DisabledReason DisabledReason
	Protocol       PortMappingProtocol
	State          PortMappingState
	ExternalIP     netip.Addr
	Mappings       []PortMapping
	RenewalsTotal  uint64
	FailuresTotal  uint64
	AttemptCount   uint32
	LastSuccessAt  time.Time
	UpdatedAt      time.Time
	LastError      string
	CGNATSuspected bool
}

// AddMappingRequest asks a gateway to create or refresh a mapping.
type AddMappingRequest struct {
	Transport             MappingTransport
	InternalIP            netip.Addr
	InternalPort          uint16
	PreferredExternalPort uint16
	Description           string
	Lease                 time.Duration
}

// AddedMapping is a gateway-confirmed mapping. Lease is the gateway-reported
// lifetime; zero means permanent or unknown.
type AddedMapping struct {
	ExternalPort uint16
	ExternalIP   netip.Addr
	Lease        time.Duration
}

// DeleteMappingRequest asks a gateway to remove a mapping or verify its owner.
type DeleteMappingRequest struct {
	Transport    MappingTransport
	InternalIP   netip.Addr
	InternalPort uint16
	ExternalPort uint16
}

// Discoverer finds a usable gateway for one protocol.
type Discoverer interface {
	Protocol() PortMappingProtocol
	Discover(ctx context.Context) (Gateway, error)
}

// Gateway is one discovered gateway's port-mapping control surface.
type Gateway interface {
	Protocol() PortMappingProtocol
	ExternalIP(ctx context.Context) (netip.Addr, error)
	AddMapping(ctx context.Context, req AddMappingRequest) (AddedMapping, error)
	DeleteMapping(ctx context.Context, req DeleteMappingRequest) error
	// VerifyMapping reports whether the gateway's current mapping for
	// (transport, external port) points to internal IP:port. It returns
	// ErrOwnershipUnsupported when the protocol cannot answer.
	VerifyMapping(ctx context.Context, req DeleteMappingRequest) (bool, error)
	Close() error
}

// TargetSource supplies the current list of desired mapping targets.
type TargetSource interface {
	Targets(ctx context.Context) ([]PortMappingTarget, error)
}

// RouteResolver resolves the IPv4 default gateway and preferred source address.
type RouteResolver interface {
	DefaultRoute(ctx context.Context) (gateway netip.Addr, source netip.Addr, err error)
}

// PortMappingProvider exposes a live mapping snapshot (implemented by Supervisor).
type PortMappingProvider interface {
	PortMappingSnapshot() PortMappingSnapshot
}

// TargetSkip records a listener that was intentionally not mapped.
type TargetSkip struct {
	Plane     MappingPlane
	Transport MappingTransport
	Port      uint16
	Reason    string
}

// Sentinel errors used for classification and tests.
var (
	ErrNoGateway              = errors.New("portmapping: no gateway found")
	ErrAuthRequired           = errors.New("portmapping: gateway authorization required")
	ErrPortConflict           = errors.New("portmapping: external port conflict")
	ErrGatewayRejected        = errors.New("portmapping: gateway rejected request")
	ErrGatewayUnreachable     = errors.New("portmapping: gateway unreachable")
	ErrUnsupported            = errors.New("portmapping: unsupported operation")
	ErrNoSuchMapping          = errors.New("portmapping: mapping not found")
	ErrOwnershipUnsupported   = errors.New("portmapping: ownership verification unsupported")
	ErrPermanentLeaseRequired = errors.New("portmapping: gateway requires a permanent lease")
)

// NormalizePortMappingMode trims, lowercases, and validates a mapping mode.
// The empty string defaults to "auto".
func NormalizePortMappingMode(raw string) (PortMappingMode, error) {
	mode := PortMappingMode(strings.ToLower(strings.TrimSpace(raw)))
	if mode == "" {
		return PortMappingModeAuto, nil
	}
	switch mode {
	case PortMappingModeAuto, PortMappingModeUPnP, PortMappingModeNATPMP, PortMappingModeOff:
		return mode, nil
	default:
		return "", fmt.Errorf("port_mapping: invalid value %q (expected auto, upnp, natpmp, or off)", raw)
	}
}

// ResolvePortMappingMode resolves the effective mode and disabled reason.
// Precedence: forced-private > --disable-nat/DisableNAT > configured "off".
// The returned mode is the normalized configured preference even when disabled.
func ResolvePortMappingMode(raw string, natDisabled bool, force ReachabilityMode) (PortMappingMode, DisabledReason, error) {
	mode, err := NormalizePortMappingMode(raw)
	if err != nil {
		return "", "", err
	}
	if force == ReachabilityPrivate {
		return mode, PortMappingDisabledForcedPrivate, nil
	}
	if natDisabled {
		return mode, PortMappingDisabledNATDisabled, nil
	}
	if mode == PortMappingModeOff {
		return mode, PortMappingDisabledOff, nil
	}
	return mode, PortMappingDisabledNone, nil
}

// RangePrivateCGNAT is RFC 6598 carrier-grade NAT address space.
var RangePrivateCGNAT = netip.MustParsePrefix("100.64.0.0/10")

// ClassifyExternalIP reports whether ip is globally routable and whether it is
// a private/CGNAT address that suggests double NAT / carrier-grade NAT.
func ClassifyExternalIP(ip netip.Addr) (global bool, cgnat bool) {
	if !ip.IsValid() || ip.IsUnspecified() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() {
		return false, false
	}
	if ip.Is4() {
		v4 := ip.As4()
		if v4[0] == 0 || v4[0] >= 224 || (v4[0] == 169 && v4[1] == 254) {
			return false, false
		}
	}
	if RangePrivateCGNAT.Contains(ip) {
		return false, true
	}
	if ip.IsPrivate() {
		return false, true
	}
	return true, false
}

// HasActiveMapping reports whether at least one mapping entry is active and
// still valid at now (permanent entries with a zero expiry always count).
func (s PortMappingSnapshot) HasActiveMapping(now time.Time) bool {
	for _, m := range s.Mappings {
		if m.State != PortMappingEntryActive {
			continue
		}
		if m.LeaseExpiresAt.IsZero() || m.LeaseExpiresAt.After(now) {
			return true
		}
	}
	return false
}

// DeriveReachability computes the conservative internet reachability verdict.
// internetReachable is true only for reachable_direct. forced reports that the
// public/private reachability was operator-forced rather than AutoNAT-probed.
func DeriveReachability(nat pbv1.NATReachability, force ReachabilityMode, relayCount int, pm PortMappingSnapshot) (verdict InternetReachability, internetReachable bool, forced bool) {
	now := time.Now()
	if !pm.UpdatedAt.IsZero() {
		now = pm.UpdatedAt
	}
	switch force {
	case ReachabilityPrivate:
		if relayCount > 0 {
			return InternetReachabilityRelayedOnly, false, true
		}
		return InternetReachabilityUnknown, false, true
	case ReachabilityPublic:
		return InternetReachabilityReachableDirect, true, true
	}
	if nat == pbv1.NATReachability_NAT_REACHABILITY_PUBLIC {
		return InternetReachabilityReachableDirect, true, false
	}
	if pm.CGNATSuspected && pm.HasActiveMapping(now) {
		return InternetReachabilityCGNATSuspected, false, false
	}
	if nat == pbv1.NATReachability_NAT_REACHABILITY_RELAYED {
		return InternetReachabilityRelayedOnly, false, false
	}
	if pm.HasActiveMapping(now) {
		return InternetReachabilityMappedUnverified, false, false
	}
	return InternetReachabilityUnknown, false, false
}

// sanitizeURLPattern strips control URLs, host:port authority, and userinfo.
var sanitizeURLPattern = regexp.MustCompile(`(?i)\b(?:https?|ftp)://[^\s"']+`)

// SanitizeErrorText converts an arbitrary gateway error into a bounded,
// local-log-safe string: no URLs, userinfo, control characters, or run of
// whitespace; truncated to 200 bytes.
func SanitizeErrorText(text string) string {
	if text == "" {
		return ""
	}
	cleaned := sanitizeURLPattern.ReplaceAllString(text, "<url>")
	cleaned = sanitizeUserinfo(cleaned)
	cleaned = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, cleaned)
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	if len(cleaned) > 200 {
		cleaned = strings.TrimSpace(cleaned[:200])
	}
	return cleaned
}

func sanitizeUserinfo(text string) string {
	// Replace "user:secret@" occurrences with "<redacted>@".
	at := strings.IndexByte(text, '@')
	if at <= 0 {
		return text
	}
	prefix := text[:at]
	if strings.Contains(prefix, " ") {
		return text
	}
	if strings.ContainsRune(prefix, ':') {
		return "<redacted>" + text[at:]
	}
	return text
}

// ErrorCategory maps an error to a short, sanitized diagnostics category.
func ErrorCategory(err error) string {
	if err == nil {
		return ""
	}
	switch {
	case errors.Is(err, ErrNoGateway):
		return "no_gateway"
	case errors.Is(err, ErrAuthRequired):
		return "auth_required"
	case errors.Is(err, ErrPortConflict):
		return "port_conflict"
	case errors.Is(err, ErrGatewayRejected):
		return "gateway_rejected"
	case errors.Is(err, ErrGatewayUnreachable):
		return "gateway_unreachable"
	case errors.Is(err, ErrUnsupported), errors.Is(err, ErrOwnershipUnsupported):
		return "unsupported"
	case errors.Is(err, ErrPermanentLeaseRequired):
		return "gateway_rejected"
	case errors.Is(err, ErrNoSuchMapping):
		return "no_such_mapping"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "network failure"),
		strings.Contains(msg, "no route"), strings.Contains(msg, "out of resources"):
		return "gateway_unreachable"
	case strings.Contains(msg, "not authorized"), strings.Contains(msg, "refused"),
		strings.Contains(msg, "401"), strings.Contains(msg, "403"),
		strings.Contains(msg, "606"):
		return "auth_required"
	case strings.Contains(msg, "unsupported version"), strings.Contains(msg, "unsupported opcode"),
		strings.Contains(msg, "pcp"):
		return "unsupported"
	}
	return "gateway_error"
}
