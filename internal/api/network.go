package api

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// networkQueueSnapshotLimit bounds how many per-swarm queue rows diagnostics
// carry, keeping the response small and deterministic.
const networkQueueSnapshotLimit = 32

// NetworkControls holds the Core M33 network-control wiring the RPC layer needs.
//
// Restart-only construction decisions (whether the clients were built with a
// proxy dialer at all, whether inbound listeners were suppressed) are recorded
// here so SetNetworkPolicy can reject a live change instead of pretending to
// apply one.
type NetworkControls struct {
	Proxy             *ppnet.Proxy
	Filter            *ppnet.Filter
	Limits            *ppnet.Limits
	Swarm             *data.SwarmEngine
	Counters          *ppnet.Counters
	OpenQueueMaxWait  time.Duration
	OpenQueueMaxDepth int
	FilterFile        string
	FilterReloadSecs  uint32
	ProxyAllowInbound bool
	ProxyConfigured   bool // the daemon was constructed with the proxy enabled
	// ProxyUsername is the in-memory account name. It is not a secret, but it is
	// never returned by a read RPC either.
	ProxyUsername string
}

// AttachNetworkIPPreference wires the Core M39 read/save accessors. The value is
// restart-only: saving it persists toml and the running host keeps its current
// families until the daemon restarts.
func (s *GRPCServer) AttachNetworkIPPreference(get func() string, save func(string) error) {
	s.networkIPPreference = get
	s.saveNetworkIPPreference = save
}

// AttachNetworkControls wires the Core M33 network controls into the daemon API.
func (s *GRPCServer) AttachNetworkControls(controls *NetworkControls) {
	s.networkControls = controls
}

// networkPolicy builds the effective, redacted policy view. It never returns a
// credential, and the proxy URL is reduced to scheme://host:port.
func (s *GRPCServer) networkPolicy() *pbv1.NetworkPolicy {
	policy := &pbv1.NetworkPolicy{}
	if s.networkIPPreference != nil {
		policy.IpPreference = s.networkIPPreference()
	}
	if s.host != nil {
		policy.IpFallback = s.host.IPFallback()
		policy.ListenFamilies = s.host.ListenFamilies()
		policy.AnnounceFamilies = s.host.AnnounceFamilies()
	}
	if s.bandwidthGov != nil {
		bw := s.bandwidthGov.Policy()
		policy.Bandwidth = bw
		policy.EffectiveUploadBps = bw.GetEffectiveUploadBps()
		policy.EffectiveDownloadBps = bw.GetEffectiveDownloadBps()
		policy.ActiveWindowLabel = bw.GetActiveWindowLabel()
		policy.UpdatedAt = bw.GetUpdatedAt()
	}
	controls := s.networkControls
	if controls == nil {
		return policy
	}
	if limits := controls.Limits; limits != nil {
		pol := limits.Policy()
		if policy.Bandwidth == nil {
			policy.Bandwidth = &pbv1.BandwidthPolicy{}
		}
		policy.Bandwidth.PerTransferUploadBps = pol.PerTransfer.UploadBps
		policy.Bandwidth.PerTransferDownloadBps = pol.PerTransfer.DownloadBps
		policy.Bandwidth.PerPeerUploadBps = pol.PerPeer.UploadBps
		policy.Bandwidth.PerPeerDownloadBps = pol.PerPeer.DownloadBps
		planes := make([]string, 0, len(pol.Planes))
		for plane := range pol.Planes {
			planes = append(planes, plane)
		}
		sort.Strings(planes)
		for _, plane := range planes {
			spec := pol.Planes[plane]
			policy.Planes = append(policy.Planes, &pbv1.PlaneBandwidth{
				Plane: plane, UploadBps: spec.UploadBps, DownloadBps: spec.DownloadBps,
			})
		}
	}
	policy.Proxy = s.proxyPolicy()
	policy.IpFilter = s.ipFilterPolicy()
	if controls.Swarm != nil {
		goal := controls.Swarm.SeedGoalPolicy()
		policy.SeedGoals = &pbv1.SeedGoalPolicy{
			Enabled:     goal.Enabled,
			Mode:        goal.Mode,
			Ratio:       goal.Ratio,
			TimeSeconds: goal.TimeSeconds,
		}
		maxWait, maxDepth := controls.Swarm.OpenQueuePolicy()
		policy.OpenQueue = &pbv1.OpenQueuePolicy{
			MaxWaitMs: uint32(maxWait / time.Millisecond),
			MaxDepth:  uint32(maxDepth),
		}
	}
	return policy
}

// proxyPolicy renders the redacted proxy view.
func (s *GRPCServer) proxyPolicy() *pbv1.ProxyPolicy {
	controls := s.networkControls
	if controls == nil || controls.Proxy == nil {
		return &pbv1.ProxyPolicy{State: ppnet.ProxyStateUnconfigured}
	}
	proxy := controls.Proxy
	snapshot := proxy.Snapshot()
	return &pbv1.ProxyPolicy{
		Enabled:               proxy.Enabled(),
		Url:                   proxy.RedactedURL(),
		CredentialsConfigured: proxy.CredentialsConfigured(),
		KillSwitch:            proxy.KillSwitch(),
		AutoRecover:           proxy.AutoRecover(),
		DisableIpv6Targets:    proxy.DisableIPv6Targets(),
		AllowInbound:          controls.ProxyAllowInbound,
		State:                 snapshot.State,
	}
}

// ipFilterPolicy renders the filter view including the live entry count.
func (s *GRPCServer) ipFilterPolicy() *pbv1.IPFilterPolicy {
	controls := s.networkControls
	if controls == nil || controls.Filter == nil {
		return &pbv1.IPFilterPolicy{Mode: string(ppnet.FilterOff), AppliesTo: "new_connections"}
	}
	snap := controls.Filter.Snapshot()
	policy := &pbv1.IPFilterPolicy{
		Mode:          string(snap.Mode),
		File:          controls.FilterFile,
		ReloadSeconds: controls.FilterReloadSecs,
		LoadedEntries: uint32(len(snap.Entries)),
		LastError:     snap.LastError,
		AppliesTo:     "new_connections",
	}
	if !snap.LoadedAt.IsZero() {
		policy.LoadedAt = snap.LoadedAt.Unix()
	}
	// The inline list is echoed only when it came from the inline list, never when
	// it came from a file (the file path is enough and keeps responses small).
	for _, prefix := range snap.Entries {
		policy.Cidrs = append(policy.Cidrs, prefix.String())
	}
	if len(policy.Cidrs) > 256 {
		policy.Cidrs = policy.Cidrs[:256]
	}
	return policy
}

// networkStatus builds the live control counters.
func (s *GRPCServer) networkStatus() *pbv1.NetworkStatus {
	status := &pbv1.NetworkStatus{
		PerTransferEnforcedOnPublicPlane: data.PerTransferEnforcedOnPublicPlane(),
	}
	controls := s.networkControls
	if controls == nil {
		return status
	}
	if proxy := controls.Proxy; proxy != nil && proxy.Enabled() {
		snapshot := proxy.Snapshot()
		status.ProxyState = snapshot.State
		status.ProxyLastProbeAt = snapshot.LastProbeAt
		status.ProxyConsecutiveFailures = uint32(snapshot.ConsecutiveFailures)
		status.ProxyDialsTotal = snapshot.DialsTotal
		status.ProxyDialFailuresTotal = snapshot.DialFailuresTotal
		status.UnsupportedTransportsDisabled = proxyDisabledTransports(proxy)
	} else {
		status.ProxyState = ppnet.ProxyStateUnconfigured
	}
	if counters := controls.Counters; counters != nil {
		status.FilteredInboundTotal = counters.FilteredInboundTotal()
		status.FilteredOutboundTotal = counters.FilteredOutboundTotal()
		status.KillSwitchBlocksTotal = counters.KillSwitchBlocksTotal()
	}
	if swarm := controls.Swarm; swarm != nil {
		stats := swarm.DebridStreamStats()
		sort.Slice(stats, func(i, j int) bool {
			if stats[i].Waiting != stats[j].Waiting {
				return stats[i].Waiting > stats[j].Waiting
			}
			return stats[i].InfoHash < stats[j].InfoHash
		})
		var waiters uint32
		for _, entry := range stats {
			waiters += uint32(entry.Waiting)
		}
		status.OpenQueueWaiters = waiters
		status.OpenQueueDepth = uint32(len(stats))
		if len(stats) > networkQueueSnapshotLimit {
			stats = stats[:networkQueueSnapshotLimit]
		}
		for _, entry := range stats {
			status.Queue = append(status.Queue, &pbv1.SwarmQueueDepth{
				InfoHash:     entry.InfoHash,
				Open:         uint32(entry.Open),
				Pending:      uint32(entry.Pending),
				Waiting:      uint32(entry.Waiting),
				Limit:        uint32(entry.Limit),
				OldestWaitMs: entry.OldestWaitMS,
			})
		}
		status.SeedGoalHitsTotal = swarm.SeedGoalHitsTotal()
		status.PausedSwarms = uint32(swarm.PausedSwarmCount())
	}
	return status
}

// proxyDisabledTransports lists what the daemon disabled because it cannot be
// proxied. It is the honest counterpart of the traffic table.
func proxyDisabledTransports(proxy *ppnet.Proxy) []string {
	if proxy == nil || !proxy.Enabled() {
		return nil
	}
	disabled := []string{"mainline_dht", "utp", "quic", "mdns", "webseeds", "udp_trackers"}
	if proxy.DisableIPv6Targets() {
		disabled = append(disabled, "ipv6_targets")
	}
	return disabled
}

// NetworkTelemetrySnapshot implements diag.NetworkControlsProvider so the same
// redacted rendering feeds GetDiagnostics and Prometheus /metrics.
func (s *GRPCServer) NetworkTelemetrySnapshot() (*pbv1.NetworkPolicy, *pbv1.NetworkStatus) {
	return s.networkPolicy(), s.networkStatus()
}

// GetNetworkPolicy returns the effective M33 policy (redacted).
func (s *GRPCServer) GetNetworkPolicy(_ context.Context, _ *pbv1.GetNetworkPolicyRequest) (*pbv1.GetNetworkPolicyResponse, error) {
	return &pbv1.GetNetworkPolicyResponse{Policy: s.networkPolicy()}, nil
}

// SetNetworkPolicy applies every live-changeable control and rejects restart-only
// changes instead of silently ignoring them.
func (s *GRPCServer) SetNetworkPolicy(ctx context.Context, req *pbv1.SetNetworkPolicyRequest) (*pbv1.SetNetworkPolicyResponse, error) {
	controls := s.networkControls
	if controls == nil {
		return nil, status.Error(codes.FailedPrecondition, "network controls are not initialized")
	}
	policy := req.GetPolicy()
	if policy == nil {
		return nil, status.Error(codes.InvalidArgument, "set network policy: policy is required")
	}

	restartRequired := false
	// 0. Core M39: ip_preference is accepted, persisted and applied on restart.
	if prefRaw := strings.ToLower(strings.TrimSpace(policy.GetIpPreference())); prefRaw != "" {
		switch prefRaw {
		case "auto", "ipv4", "ipv6":
		default:
			return nil, status.Errorf(codes.InvalidArgument, "set network policy: ip_preference must be auto, ipv4 or ipv6")
		}
		current := ""
		if s.networkIPPreference != nil {
			current = s.networkIPPreference()
		}
		if prefRaw != current {
			if s.saveNetworkIPPreference == nil {
				return nil, status.Error(codes.FailedPrecondition, "set network policy: ip_preference is not persistable")
			}
			if err := s.saveNetworkIPPreference(prefRaw); err != nil {
				return nil, status.Errorf(codes.Internal, "set network policy: persist ip_preference: %v", err)
			}
			restartRequired = true
		}
		policy.IpPreference = prefRaw
	}

	// 1. Restart-only fields are rejected, never silently ignored.
	if proxy := policy.GetProxy(); proxy != nil && proxy.GetEnabled() != controls.ProxyConfigured {
		return nil, status.Errorf(codes.FailedPrecondition,
			"set network policy: proxy.enabled is restart-only (running %t, requested %t)",
			controls.ProxyConfigured, proxy.GetEnabled())
	}

	// 2. Bandwidth: legacy fields 1-7 through the governor, M33 fields 8-11 through Limits.
	if bw := policy.GetBandwidth(); bw != nil {
		if s.bandwidthGov == nil {
			return nil, status.Error(codes.FailedPrecondition, "bandwidth governor is not initialized")
		}
		current := s.bandwidthGov.Policy()
		merged := &pbv1.BandwidthPolicy{
			UploadBps:              bw.GetUploadBps(),
			DownloadBps:            bw.GetDownloadBps(),
			Schedules:              bw.GetSchedules(),
			PerTransferUploadBps:   current.GetPerTransferUploadBps(),
			PerTransferDownloadBps: current.GetPerTransferDownloadBps(),
			PerPeerUploadBps:       current.GetPerPeerUploadBps(),
			PerPeerDownloadBps:     current.GetPerPeerDownloadBps(),
		}
		updated, err := s.bandwidthGov.SetPolicy(merged)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
		}
		if s.repo != nil {
			if perr := s.repo.UpsertBandwidthPolicy(ctx, updated); perr != nil {
				return nil, status.Errorf(codes.Internal, "persist bandwidth policy: %v", perr)
			}
		}
	}

	// 3. M33 limit classes.
	if controls.Limits != nil {
		next := controls.Limits.Policy()
		if bw := policy.GetBandwidth(); bw != nil {
			next.PerTransfer = ppnet.Spec{UploadBps: bw.GetPerTransferUploadBps(), DownloadBps: bw.GetPerTransferDownloadBps()}
			next.PerPeer = ppnet.Spec{UploadBps: bw.GetPerPeerUploadBps(), DownloadBps: bw.GetPerPeerDownloadBps()}
		}
		if planes := policy.GetPlanes(); len(planes) > 0 {
			next.Planes = map[string]ppnet.Spec{}
			for _, plane := range planes {
				name := strings.ToLower(strings.TrimSpace(plane.GetPlane()))
				if _, err := ppnet.PlaneOf(name); err != nil {
					return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
				}
				next.Planes[name] = ppnet.Spec{UploadBps: plane.GetUploadBps(), DownloadBps: plane.GetDownloadBps()}
			}
		}
		if err := controls.Limits.SetPolicy(next); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
		}
	}

	// 4. Proxy target and switches (the construction decision was checked above).
	if proxy := policy.GetProxy(); proxy != nil && controls.Proxy != nil {
		if url := strings.TrimSpace(proxy.GetUrl()); url != "" {
			password := ""
			if proxy.Password != nil {
				password = proxy.GetPassword()
			}
			username := controls.ProxyUsername
			if proxy.Username != nil {
				username = proxy.GetUsername()
				controls.ProxyUsername = username
			}
			if password != "" {
				if err := controls.Proxy.SetPassword(username, password); err != nil {
					return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
				}
			}
			if err := controls.Proxy.SetTarget(url, username, password); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
			}
		} else if proxy.Username != nil || proxy.Password != nil {
			username := controls.ProxyUsername
			if proxy.Username != nil {
				username = proxy.GetUsername()
				controls.ProxyUsername = username
			}
			if err := controls.Proxy.SetPassword(username, proxy.GetPassword()); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
			}
		}
		controls.Proxy.SetKillSwitch(proxy.GetKillSwitch())
		controls.Proxy.SetAutoRecover(proxy.GetAutoRecover())
		controls.Proxy.SetDisableIPv6Targets(proxy.GetDisableIpv6Targets())
	}

	// 5. IP filter (live, atomic snapshot swap).
	if filter := policy.GetIpFilter(); filter != nil && controls.Filter != nil {
		if err := s.applyNetworkFilter(controls, filter); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
		}
	}

	// 6. Seed goals (live) and the bounded queue policy (live).
	if controls.Swarm != nil {
		if goal := policy.GetSeedGoals(); goal != nil {
			if err := controls.Swarm.SetSeedGoalPolicy(data.SeedGoalPolicy{
				Enabled:     goal.GetEnabled(),
				Mode:        goal.GetMode(),
				Ratio:       goal.GetRatio(),
				TimeSeconds: goal.GetTimeSeconds(),
			}); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "set network policy: %v", err)
			}
		}
		if queue := policy.GetOpenQueue(); queue != nil && (queue.GetMaxWaitMs() > 0 || queue.GetMaxDepth() > 0) {
			controls.Swarm.SetOpenQueuePolicy(
				time.Duration(queue.GetMaxWaitMs())*time.Millisecond,
				int(queue.GetMaxDepth()),
			)
		}
	}

	resp := s.networkPolicy()
	resp.RestartRequired = restartRequired || resp.GetIpPreference() != policy.GetIpPreference()
	return &pbv1.SetNetworkPolicyResponse{Policy: resp, RestartRequired: restartRequired}, nil
}

// applyNetworkFilter validates and installs a CIDR filter update.
func (s *GRPCServer) applyNetworkFilter(controls *NetworkControls, filter *pbv1.IPFilterPolicy) error {
	mode, err := ppnet.ParseFilterMode(filter.GetMode())
	if err != nil {
		return err
	}
	prefixes, err := ppnet.ParseCIDRs(filter.GetCidrs())
	if err != nil {
		return err
	}
	source := "rpc"
	if path := strings.TrimSpace(filter.GetFile()); path != "" {
		filePrefixes, ferr := ppnet.LoadCIDRFile(path)
		if ferr != nil {
			return ferr
		}
		prefixes = append(prefixes, filePrefixes...)
		controls.FilterFile = path
		source = path
	}
	if mode != ppnet.FilterOff && len(prefixes) == 0 {
		return fmt.Errorf("mode %q needs at least one CIDR or a file", mode)
	}
	if err := controls.Filter.Replace(mode, prefixes, source); err != nil {
		return err
	}
	if filter.GetReloadSeconds() > 0 {
		controls.FilterReloadSecs = filter.GetReloadSeconds()
	}
	return nil
}

// SetSwarmSeedGoal sets or clears a per-swarm goal override and can resume a
// paused swarm immediately.
func (s *GRPCServer) SetSwarmSeedGoal(_ context.Context, req *pbv1.SetSwarmSeedGoalRequest) (*pbv1.SetSwarmSeedGoalResponse, error) {
	controls := s.networkControls
	if controls == nil || controls.Swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "network controls are not initialized")
	}
	infoHash := strings.ToLower(strings.TrimSpace(req.GetInfoHash()))
	if infoHash == "" {
		return nil, status.Error(codes.InvalidArgument, "set swarm seed goal: info_hash is required")
	}
	var override *data.SeedGoalPolicy
	if !req.GetClearOverride() {
		goal := data.SeedGoalPolicy{
			Enabled:     true,
			Mode:        "either",
			Ratio:       req.GetRatio(),
			TimeSeconds: req.GetTimeSeconds(),
		}
		if req.Mode != nil {
			goal.Mode = req.GetMode()
		}
		if req.Ratio == nil && req.TimeSeconds == nil {
			// No override values: only resume/clear is meaningful.
			override = nil
		} else {
			override = &goal
		}
	}
	if err := controls.Swarm.SetSwarmSeedGoal(infoHash, override, req.GetResume()); err != nil {
		if errors.Is(err, data.ErrSeedGoalSwarmNotFound) {
			return nil, status.Errorf(codes.NotFound, "set swarm seed goal: %v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "set swarm seed goal: %v", err)
	}
	return &pbv1.SetSwarmSeedGoalResponse{Policy: s.networkPolicy()}, nil
}

// ReloadNetworkFilter re-reads the configured CIDR file and swaps the snapshot.
func (s *GRPCServer) ReloadNetworkFilter(_ context.Context, _ *pbv1.ReloadNetworkFilterRequest) (*pbv1.ReloadNetworkFilterResponse, error) {
	controls := s.networkControls
	if controls == nil || controls.Filter == nil {
		return nil, status.Error(codes.FailedPrecondition, "network controls are not initialized")
	}
	path := controls.FilterFile
	if path == "" {
		return nil, status.Error(codes.FailedPrecondition, "network filter has no file to reload")
	}
	prefixes, err := ppnet.LoadCIDRFile(path)
	if err != nil {
		// Keep the previous snapshot: a half-parsed list must never admit a peer.
		_ = controls.Filter.Replace(controls.Filter.Mode(), controls.Filter.Snapshot().Entries, path)
		return nil, status.Errorf(codes.InvalidArgument, "reload network filter: %v", err)
	}
	if err := controls.Filter.Replace(controls.Filter.Mode(), prefixes, path); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "reload network filter: %v", err)
	}
	return &pbv1.ReloadNetworkFilterResponse{IpFilter: s.ipFilterPolicy()}, nil
}
