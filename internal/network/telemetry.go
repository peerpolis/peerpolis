package network

import (
	"net/netip"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// PortMappingModeToProto converts a Go mapping mode to its proto enum.
func PortMappingModeToProto(mode PortMappingMode) pbv1.PortMappingMode {
	switch mode {
	case PortMappingModeAuto:
		return pbv1.PortMappingMode_PORT_MAPPING_MODE_AUTO
	case PortMappingModeUPnP:
		return pbv1.PortMappingMode_PORT_MAPPING_MODE_UPNP
	case PortMappingModeNATPMP:
		return pbv1.PortMappingMode_PORT_MAPPING_MODE_NATPMP
	case PortMappingModeOff:
		return pbv1.PortMappingMode_PORT_MAPPING_MODE_OFF
	default:
		return pbv1.PortMappingMode_PORT_MAPPING_MODE_UNSPECIFIED
	}
}

func portMappingProtocolToProto(p PortMappingProtocol) pbv1.PortMappingProtocol {
	switch p {
	case PortMappingProtocolUPnP:
		return pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_UPNP
	case PortMappingProtocolNATPMP:
		return pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_NATPMP
	default:
		return pbv1.PortMappingProtocol_PORT_MAPPING_PROTOCOL_UNSPECIFIED
	}
}

// PortMappingStateToProto converts a supervisor state to its proto enum.
func PortMappingStateToProto(s PortMappingState) pbv1.PortMappingState {
	switch s {
	case PortMappingStateDisabled:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_DISABLED
	case PortMappingStateDiscovering:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_DISCOVERING
	case PortMappingStateActive:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE
	case PortMappingStatePartial:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_PARTIAL
	case PortMappingStateUnavailable:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_UNAVAILABLE
	case PortMappingStateError:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_ERROR
	default:
		return pbv1.PortMappingState_PORT_MAPPING_STATE_UNKNOWN
	}
}

func portMappingEntryStateToProto(s PortMappingEntryState) pbv1.PortMappingEntryState {
	switch s {
	case PortMappingEntryPending:
		return pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_PENDING
	case PortMappingEntryActive:
		return pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ACTIVE
	case PortMappingEntryConflict:
		return pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_CONFLICT
	case PortMappingEntryError:
		return pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ERROR
	default:
		return pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_UNKNOWN
	}
}

// InternetReachabilityToProto converts a verdict to its proto enum.
func InternetReachabilityToProto(v InternetReachability) pbv1.InternetReachability {
	switch v {
	case InternetReachabilityMappedUnverified:
		return pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED
	case InternetReachabilityReachableDirect:
		return pbv1.InternetReachability_INTERNET_REACHABILITY_REACHABLE_DIRECT
	case InternetReachabilityRelayedOnly:
		return pbv1.InternetReachability_INTERNET_REACHABILITY_RELAYED_ONLY
	case InternetReachabilityCGNATSuspected:
		return pbv1.InternetReachability_INTERNET_REACHABILITY_CGNAT_SUSPECTED
	default:
		return pbv1.InternetReachability_INTERNET_REACHABILITY_UNKNOWN
	}
}

// PortMappingSnapshotToProto converts a mapping snapshot into the diagnostics
// proto message. Ordering is preserved from the supervisor (deterministic).
func PortMappingSnapshotToProto(s PortMappingSnapshot) *pbv1.PortMappingStatus {
	status := &pbv1.PortMappingStatus{
		Enabled:        s.Enabled,
		Mode:           PortMappingModeToProto(s.Mode),
		Protocol:       portMappingProtocolToProto(s.Protocol),
		State:          PortMappingStateToProto(s.State),
		ExternalIp:     addrString(s.ExternalIP),
		RenewalsTotal:  s.RenewalsTotal,
		FailuresTotal:  s.FailuresTotal,
		LastSuccessAt:  unixOrZero(s.LastSuccessAt),
		LastError:      s.LastError,
		CgnatSuspected: s.CGNATSuspected,
		DisabledReason: string(s.DisabledReason),
		AttemptCount:   s.AttemptCount,
		UpdatedAt:      unixOrZero(s.UpdatedAt),
	}
	for _, m := range s.Mappings {
		status.Mappings = append(status.Mappings, &pbv1.PortMappingInfo{
			Protocol:       portMappingProtocolToProto(m.Protocol),
			Transport:      string(m.Target.Transport),
			Purpose:        string(m.Target.Plane),
			InternalPort:   uint32(m.Target.InternalPort),
			ExternalPort:   uint32(m.ExternalPort),
			ExternalIp:     addrString(m.ExternalIP),
			LeaseExpiresAt: unixOrZero(m.LeaseExpiresAt),
			State:          portMappingEntryStateToProto(m.State),
			LastError:      m.LastError,
			AttemptCount:   m.Attempts,
			UpdatedAt:      unixOrZero(m.UpdatedAt),
		})
	}
	return status
}

func addrString(addr netip.Addr) string {
	if !addr.IsValid() {
		return ""
	}
	return addr.String()
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

// ReachabilityTestResultToProto converts a Milestone 16.1 result into the
// additive diagnostics/RPC proto message. A nil result produces nil, so an
// older or not-yet-tested daemon omits the field. Staleness is computed from
// the supplied clock; the RPC response never reports stale evidence as current.
func ReachabilityTestResultToProto(res *ReachabilityTestResult, now time.Time) *pbv1.PortReachabilityTestResult {
	if res == nil {
		return nil
	}
	out := &pbv1.PortReachabilityTestResult{
		Verdict:           ReachabilityVerdictToProto(res.Verdict),
		ExternalIp:        addrString(res.ExternalIP),
		TestedAt:          unixOrZero(res.TestedAt),
		ValidUntil:        unixOrZero(res.ValidUntil),
		ElapsedMs:         uint64(maxDuration(res.Elapsed).Milliseconds()),
		ProberPeerId:      res.ProberPeerID,
		ProberPeerIdShort: ShortReachabilityPeerID(res.ProberPeerID),
		ErrorCode:         res.ErrorCode,
		RemediationKey:    res.RemediationKey,
		RetryAfterSeconds: uint32(maxDuration(res.RetryAfter) / time.Second),
		MappingState:      PortMappingStateToProto(res.MappingState),
		Stale:             res.Stale(now),
		TargetsTruncated:  res.TargetsTruncated,
	}
	for _, t := range res.Targets {
		out.Targets = append(out.Targets, &pbv1.PortReachabilityTargetResult{
			Transport:    ReachabilityTransportToProto(t.Endpoint.Transport),
			Purpose:      t.Endpoint.Purpose,
			InternalPort: uint32(t.Endpoint.InternalPort),
			ExternalPort: uint32(t.Endpoint.ExternalPort),
			ExternalIp:   addrString(t.Endpoint.ExternalIP),
			State:        ReachabilityTargetStateToProto(t.State),
			Evidence:     string(t.Evidence),
			LatencyMs:    uint64(maxDuration(t.Latency).Milliseconds()),
			ErrorCode:    t.ErrorCode,
			MappingState: portMappingEntryStateToProto(t.Endpoint.MappingState),
		})
	}
	return out
}

func maxDuration(d time.Duration) time.Duration {
	if d < 0 {
		return 0
	}
	return d
}
