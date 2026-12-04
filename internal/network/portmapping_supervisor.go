package network

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// SupervisorConfig configures the single port-mapping supervisor. Zero values
// receive production defaults; tests may compress timings.
type SupervisorConfig struct {
	Mode              PortMappingMode
	DisabledReason    DisabledReason
	Lease             time.Duration
	Targets           TargetSource
	Discoverers       []Discoverer
	Route             RouteResolver
	Logger            *slog.Logger
	Now               func() time.Time
	DiscoveryTimeout  time.Duration
	DiscoveryRetry    time.Duration
	DiscoveryRetryMax time.Duration
	MappingRetry      time.Duration
	MappingRetryMax   time.Duration
	RenewFloor        time.Duration
	ExpiryGrace       time.Duration
	RescanInterval    time.Duration
	ExternalIPRefresh time.Duration
	ReleaseTimeout    time.Duration
	CloseGrace        time.Duration
	MaxTargets        int
}

func (c *SupervisorConfig) applyDefaults() {
	if c.Lease <= 0 {
		c.Lease = time.Hour
	}
	if c.DiscoveryTimeout <= 0 {
		c.DiscoveryTimeout = 10 * time.Second
	}
	if c.DiscoveryRetry <= 0 {
		c.DiscoveryRetry = 30 * time.Second
	}
	if c.DiscoveryRetryMax <= 0 {
		c.DiscoveryRetryMax = 5 * time.Minute
	}
	if c.DiscoveryRetryMax < c.DiscoveryRetry {
		c.DiscoveryRetryMax = c.DiscoveryRetry
	}
	if c.MappingRetry <= 0 {
		c.MappingRetry = 5 * time.Second
	}
	if c.MappingRetryMax <= 0 {
		c.MappingRetryMax = 2 * time.Minute
	}
	if c.MappingRetryMax < c.MappingRetry {
		c.MappingRetryMax = c.MappingRetry
	}
	if c.RenewFloor <= 0 {
		c.RenewFloor = 15 * time.Second
	}
	if c.ExpiryGrace <= 0 {
		c.ExpiryGrace = 5 * time.Second
	}
	if c.RescanInterval <= 0 {
		c.RescanInterval = 30 * time.Second
	}
	if c.ExternalIPRefresh <= 0 {
		c.ExternalIPRefresh = 5 * time.Minute
	}
	if c.ReleaseTimeout <= 0 {
		c.ReleaseTimeout = 2 * time.Second
	}
	if c.CloseGrace <= 0 {
		c.CloseGrace = 4 * time.Second
	}
	if c.MaxTargets <= 0 {
		c.MaxTargets = 16
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

type runtimeMapping struct {
	target     PortMappingTarget
	mapping    PortMapping
	internalIP netip.Addr
	nextAction time.Time
	retries    int
	lastErr    error
}

// Supervisor owns every port mapping: discovery, establishment, renewal,
// rediscovery, status, and bounded release on shutdown.
type Supervisor struct {
	cfg    SupervisorConfig
	now    func() time.Time
	logger *slog.Logger

	mu                sync.RWMutex
	snap              PortMappingSnapshot
	gateway           Gateway
	routeSource       netip.Addr
	mappings          map[string]*runtimeMapping
	activeDiscover    int
	skipped           map[int]bool
	discoveryRetry    time.Duration
	ipRefreshAt       time.Time
	currentExternalIP netip.Addr
	lastError         string
	pendingRenewals   uint64
	pendingFailures   uint64
	pendingAttempts   uint32
	runCancel         context.CancelFunc
	done              chan struct{}
	doneOnce          sync.Once

	started atomic.Bool
	closed  atomic.Bool
}

// NewSupervisor constructs the supervisor without performing any network I/O
// and publishes an initial snapshot (disabled or discovering).
func NewSupervisor(cfg SupervisorConfig) (*Supervisor, error) {
	if cfg.Targets == nil {
		return nil, errors.New("portmapping: target source is required")
	}
	if cfg.Mode == "" {
		return nil, errors.New("portmapping: mode is required")
	}
	cfg.applyDefaults()
	now := cfg.Now()
	s := &Supervisor{
		cfg:            cfg,
		now:            cfg.Now,
		logger:         cfg.Logger,
		mappings:       make(map[string]*runtimeMapping),
		skipped:        make(map[int]bool),
		discoveryRetry: cfg.DiscoveryRetry,
		done:           make(chan struct{}),
		ipRefreshAt:    now.Add(cfg.ExternalIPRefresh),
	}
	s.snap = PortMappingSnapshot{
		Enabled:   s.enabled(),
		Mode:      cfg.Mode,
		State:     PortMappingStateDiscovering,
		UpdatedAt: now,
	}
	if !s.enabled() {
		s.snap.State = PortMappingStateDisabled
		s.snap.DisabledReason = cfg.DisabledReason
	}
	return s, nil
}

func (s *Supervisor) enabled() bool {
	return s.cfg.DisabledReason == PortMappingDisabledNone
}

// Run executes the supervisor loop until ctx is canceled. It never returns a
// mapping error: all gateway failures are reflected in the snapshot.
func (s *Supervisor) Run(ctx context.Context) error {
	s.started.Store(true)
	runCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	s.runCancel = cancel
	s.mu.Unlock()
	defer s.doneOnce.Do(func() { close(s.done) })
	defer cancel()

	if !s.enabled() {
		<-runCtx.Done()
		return nil
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-timer.C:
		}
		next := s.step(runCtx)
		if s.closed.Load() {
			return nil
		}
		delay := time.Until(next)
		if delay < 10*time.Millisecond {
			delay = 10 * time.Millisecond
		}
		timer.Reset(delay)
	}
}

// PortMappingSnapshot returns a consistent copy of the current mapping status.
func (s *Supervisor) PortMappingSnapshot() PortMappingSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.copySnapshotLocked()
}

func (s *Supervisor) copySnapshotLocked() PortMappingSnapshot {
	out := s.snap
	out.Mappings = append([]PortMapping(nil), s.snap.Mappings...)
	return out
}

func (s *Supervisor) step(ctx context.Context) time.Time {
	now := s.now()

	targets, err := s.cfg.Targets.Targets(ctx)
	if err != nil {
		s.logger.Debug("port mapping target scan failed", "err", SanitizeErrorText(err.Error()))
		s.publishScanFailure(now, "target_scan_failed")
		return now.Add(s.cfg.RescanInterval)
	}
	if len(targets) > s.cfg.MaxTargets {
		s.logger.Debug("port mapping target list truncated", "count", len(targets), "max", s.cfg.MaxTargets)
		targets = targets[:s.cfg.MaxTargets]
	}
	sort.SliceStable(targets, func(i, j int) bool {
		if targets[i].Plane != targets[j].Plane {
			return targets[i].Plane == MappingPlaneLibp2p
		}
		if targets[i].Transport != targets[j].Transport {
			return targets[i].Transport == MappingTransportTCP
		}
		return targets[i].InternalPort < targets[j].InternalPort
	})
	if len(targets) == 0 {
		if s.gateway != nil {
			// Remove mappings for listeners that no longer exist.
			s.reconcile(ctx, now, nil)
		}
		s.publishScanFailure(now, "no_mappable_listeners")
		return now.Add(s.cfg.RescanInterval)
	}

	if s.routeSource.IsValid() == false {
		if _, src, rerr := s.routeResolver().DefaultRoute(ctx); rerr == nil {
			s.routeSource = src
		}
	}

	if s.gateway == nil {
		gw, derr := s.discover(ctx)
		if derr != nil {
			s.publishScanFailure(now, ErrorCategory(derr))
			next := now.Add(s.discoveryRetry)
			s.discoveryRetry = nextBackoff(s.discoveryRetry, s.cfg.DiscoveryRetryMax)
			return next
		}
		s.gateway = gw
		s.discoveryRetry = s.cfg.DiscoveryRetry
		s.updateSnapshot(func(sn *PortMappingSnapshot) {
			sn.Protocol = gw.Protocol()
			sn.LastError = ""
		})
		if ip, ierr := gw.ExternalIP(ctx); ierr == nil && ip.IsValid() {
			s.setExternalIP(ip)
		}
		s.ipRefreshAt = now.Add(s.cfg.ExternalIPRefresh)
	}

	s.reconcile(ctx, now, targets)
	s.maybeDropGateway(ctx, now)

	now = s.now()
	if !now.Before(s.ipRefreshAt) {
		if ip, ierr := s.gateway.ExternalIP(ctx); ierr == nil && ip.IsValid() {
			if prev := s.currentExternalIP; !ipEqual(prev, ip) {
				s.setExternalIP(ip)
				s.logger.Info("port mapping external IP changed", "external_ip", ip.String())
				s.forceRenewAll(now)
			}
		}
		s.ipRefreshAt = now.Add(s.cfg.ExternalIPRefresh)
	}

	return s.finishStep(now)
}

func (s *Supervisor) routeResolver() RouteResolver {
	if s.cfg.Route != nil {
		return s.cfg.Route
	}
	return NewNetrouteResolver()
}

func (s *Supervisor) discover(ctx context.Context) (Gateway, error) {
	var lastErr error
	for i, d := range s.cfg.Discoverers {
		if s.skipped[i] {
			continue
		}
		dctx, cancel := context.WithTimeout(ctx, s.cfg.DiscoveryTimeout)
		gw, err := d.Discover(dctx)
		cancel()
		if err == nil && gw != nil {
			s.activeDiscover = i
			s.logger.Info("port mapping gateway discovered", "protocol", string(gw.Protocol()))
			return gw, nil
		}
		if err != nil {
			lastErr = err
			s.logger.Debug("port mapping discovery attempt failed",
				"protocol", string(d.Protocol()), "err", SanitizeErrorText(err.Error()))
		}
	}
	if lastErr == nil {
		lastErr = ErrNoGateway
	}
	return nil, fmt.Errorf("%w: %v", ErrNoGateway, SanitizeErrorText(lastErr.Error()))
}

func (s *Supervisor) reconcile(ctx context.Context, now time.Time, targets []PortMappingTarget) {
	desired := make(map[string]PortMappingTarget, len(targets))
	for _, t := range targets {
		desired[mappingKey(t)] = t
	}

	// Remove mappings whose listener disappeared.
	for key, rt := range s.mappings {
		if _, ok := desired[key]; ok {
			continue
		}
		s.removeMapping(ctx, key, rt)
	}

	succeeded, failed := 0, 0
	for key, target := range desired {
		internalIP, ierr := resolveInternalIP(target, s.routeSource)
		if ierr != nil {
			s.logger.Debug("port mapping target skipped", "plane", string(target.Plane),
				"transport", string(target.Transport), "port", target.InternalPort, "err", ierr)
			continue
		}
		if s.gateway.Protocol() == PortMappingProtocolNATPMP && s.routeSource.IsValid() &&
			internalIP.IsValid() && internalIP != s.routeSource {
			// NAT-PMP can only map the address used to reach the gateway.
			s.logger.Debug("port mapping target skipped (multi-homed NAT-PMP)",
				"plane", string(target.Plane), "transport", string(target.Transport),
				"port", target.InternalPort, "internal_ip", internalIP.String())
			continue
		}
		rt, ok := s.mappings[key]
		if ok {
			rt.internalIP = internalIP
		}
		if !ok {
			rt = &runtimeMapping{
				target:  target,
				mapping: PortMapping{Target: target, State: PortMappingEntryPending, CreatedAt: now},
			}
			s.mappings[key] = rt
		}
		rt.internalIP = internalIP
		if rt.mapping.State == PortMappingEntryActive && now.Before(rt.nextAction) {
			succeeded++
			continue
		}

		preferred := target.InternalPort
		if rt.mapping.ExternalPort != 0 {
			preferred = rt.mapping.ExternalPort
		}
		added, err := s.addWithFallbackPort(ctx, internalIP, target, preferred)
		if err != nil {
			failed++
			s.recordFailure(now, rt, err)
			continue
		}
		succeeded++
		s.recordSuccess(now, rt, added)
	}

	if failed > 0 {
		s.lastError = "gateway_error"
		for _, rt := range s.mappings {
			if rt.mapping.LastError != "" {
				s.lastError = rt.mapping.LastError
				break
			}
		}
	} else if succeeded > 0 {
		s.lastError = ""
	}
	if failed >= 2 {
		s.maybeSwitchProtocol(now)
	}
}

func (s *Supervisor) addWithFallbackPort(ctx context.Context, internalIP netip.Addr, target PortMappingTarget, preferred uint16) (AddedMapping, error) {
	req := AddMappingRequest{
		Transport:             target.Transport,
		InternalIP:            internalIP,
		InternalPort:          target.InternalPort,
		PreferredExternalPort: preferred,
		Description:           PortMappingDescription,
		Lease:                 s.cfg.Lease,
	}
	added, err := s.gateway.AddMapping(ctx, req)
	if errors.Is(err, ErrPortConflict) {
		alt := alternativePort(preferred)
		if alt != 0 {
			req.PreferredExternalPort = alt
			if altAdded, altErr := s.gateway.AddMapping(ctx, req); altErr == nil {
				return altAdded, nil
			}
		}
	}
	return added, err
}

func (s *Supervisor) recordSuccess(now time.Time, rt *runtimeMapping, added AddedMapping) {
	wasActive := rt.mapping.State == PortMappingEntryActive
	rt.mapping.Target = rt.target
	rt.mapping.Protocol = s.gateway.Protocol()
	rt.mapping.ExternalPort = added.ExternalPort
	rt.mapping.ExternalIP = added.ExternalIP
	rt.mapping.State = PortMappingEntryActive
	rt.mapping.LastError = ""
	rt.mapping.Attempts++
	rt.mapping.UpdatedAt = now
	if rt.mapping.CreatedAt.IsZero() {
		rt.mapping.CreatedAt = now
	}
	lease := added.Lease
	if lease > 0 {
		rt.mapping.LeaseExpiresAt = now.Add(lease)
	} else {
		rt.mapping.LeaseExpiresAt = time.Time{}
		lease = s.cfg.Lease
	}
	renew := lease/2 - lease/10
	if renew < s.cfg.RenewFloor {
		renew = s.cfg.RenewFloor
	}
	rt.mapping.RenewedAt = now
	rt.nextAction = now.Add(renew)
	rt.retries = 0
	rt.lastErr = nil
	s.pendingAttempts++
	if wasActive {
		s.pendingRenewals++
	}
}

func (s *Supervisor) recordFailure(now time.Time, rt *runtimeMapping, err error) {
	rt.mapping.State = PortMappingEntryPending
	if errors.Is(err, ErrPortConflict) {
		rt.mapping.State = PortMappingEntryConflict
	}
	rt.mapping.Attempts++
	rt.mapping.UpdatedAt = now
	rt.mapping.LastError = ErrorCategory(err)
	rt.lastErr = err
	rt.retries++
	s.pendingAttempts++
	s.pendingFailures++
	if rt.retries >= 2 {
		rt.mapping.State = PortMappingEntryError
	}
	delay := nextBackoff(s.cfg.MappingRetry, s.cfg.MappingRetryMax)
	for i := 1; i < rt.retries && delay < s.cfg.MappingRetryMax; i++ {
		delay *= 2
	}
	if delay > s.cfg.MappingRetryMax {
		delay = s.cfg.MappingRetryMax
	}
	rt.nextAction = now.Add(delay)
}

func (s *Supervisor) removeMapping(ctx context.Context, key string, rt *runtimeMapping) {
	delete(s.mappings, key)
	if s.gateway == nil {
		return
	}
	req := DeleteMappingRequest{
		Transport:    rt.target.Transport,
		InternalIP:   rt.internalIP,
		InternalPort: rt.target.InternalPort,
		ExternalPort: rt.mapping.ExternalPort,
	}
	if rt.mapping.State != PortMappingEntryActive {
		return
	}
	if err := s.gateway.DeleteMapping(ctx, req); err != nil {
		s.logger.Debug("port mapping delete failed", "err", SanitizeErrorText(err.Error()))
	}
}

func (s *Supervisor) maybeDropGateway(ctx context.Context, now time.Time) {
	if s.gateway == nil {
		return
	}
	dropped := false
	for _, rt := range s.mappings {
		if rt.retries >= 2 && rt.lastErr != nil {
			if cat := ErrorCategory(rt.lastErr); cat == "gateway_unreachable" || cat == "timeout" {
				dropped = true
				break
			}
		}
	}
	if !dropped {
		return
	}
	s.logger.Info("port mapping gateway lost; rediscovering")
	s.lastError = "gateway_unreachable"
	_ = s.gateway.Close()
	s.gateway = nil
	s.updateSnapshot(func(sn *PortMappingSnapshot) { sn.Protocol = PortMappingProtocolUnspecified })
	for _, rt := range s.mappings {
		rt.retries = 0
		rt.mapping.State = PortMappingEntryPending
	}
}

func (s *Supervisor) maybeSwitchProtocol(now time.Time) {
	if s.gateway == nil || s.gateway.Protocol() != PortMappingProtocolNATPMP {
		return
	}
	if len(s.cfg.Discoverers) < 2 || s.activeDiscover >= len(s.cfg.Discoverers)-1 {
		return
	}
	unsupported := 0
	for _, rt := range s.mappings {
		if rt.lastErr == nil {
			continue
		}
		if errors.Is(rt.lastErr, ErrUnsupported) || errors.Is(rt.lastErr, ErrGatewayRejected) {
			unsupported++
		}
	}
	if unsupported < 2 {
		return
	}
	s.logger.Info("NAT-PMP mapping unsupported; falling back to UPnP")
	s.skipped[s.activeDiscover] = true
	_ = s.gateway.Close()
	s.gateway = nil
	s.updateSnapshot(func(sn *PortMappingSnapshot) { sn.Protocol = PortMappingProtocolUnspecified })
	s.discoveryRetry = time.Second
	for _, rt := range s.mappings {
		rt.retries = 0
	}
	_ = now
}

func (s *Supervisor) finishStep(now time.Time) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	rtList := make([]*runtimeMapping, 0, len(s.mappings))
	for _, rt := range s.mappings {
		rtList = append(rtList, rt)
	}
	sort.SliceStable(rtList, func(i, j int) bool {
		a, b := rtList[i].target, rtList[j].target
		if a.Plane != b.Plane {
			return a.Plane == MappingPlaneLibp2p
		}
		if a.Transport != b.Transport {
			return a.Transport == MappingTransportTCP
		}
		return a.InternalPort < b.InternalPort
	})

	active, conflict, pending, errored := 0, 0, 0, 0
	mappings := make([]PortMapping, 0, len(rtList))
	next := now.Add(s.cfg.RescanInterval)
	for _, rt := range rtList {
		// Demote entries whose lease expired beyond the grace period.
		if rt.mapping.State == PortMappingEntryActive && !rt.mapping.LeaseExpiresAt.IsZero() &&
			now.After(rt.mapping.LeaseExpiresAt.Add(s.cfg.ExpiryGrace)) {
			rt.mapping.State = PortMappingEntryError
			rt.mapping.LastError = "lease_expired"
			rt.mapping.UpdatedAt = now
		}
		switch rt.mapping.State {
		case PortMappingEntryActive:
			active++
			if !rt.mapping.LeaseExpiresAt.IsZero() {
				expiry := rt.mapping.LeaseExpiresAt
				if rt.nextAction.Before(expiry) {
					expiry = rt.nextAction
				}
				if expiry.Before(next) {
					next = expiry
				}
			} else if rt.nextAction.Before(next) {
				next = rt.nextAction
			}
		case PortMappingEntryConflict:
			conflict++
			if rt.nextAction.Before(next) {
				next = rt.nextAction
			}
		case PortMappingEntryPending:
			pending++
			if rt.nextAction.Before(next) {
				next = rt.nextAction
			}
		default:
			errored++
			if rt.nextAction.Before(next) {
				next = rt.nextAction
			}
		}
		mappings = append(mappings, rt.mapping)
	}

	state := PortMappingStateError
	switch {
	case s.gateway == nil:
		state = PortMappingStateUnavailable
	case active > 0 && active == len(rtList) && errored == 0 && conflict == 0:
		state = PortMappingStateActive
	case active > 0:
		state = PortMappingStatePartial
	case pending > 0:
		state = PortMappingStateDiscovering
	}
	_ = errored
	_ = conflict

	s.snap.State = state
	s.snap.Mappings = mappings
	s.snap.Protocol = PortMappingProtocolUnspecified
	if s.gateway != nil {
		s.snap.Protocol = s.gateway.Protocol()
	}
	s.snap.LastError = s.lastError
	s.snap.UpdatedAt = now
	if global, cgnat := ClassifyExternalIP(s.snap.ExternalIP); !global && cgnat && active > 0 {
		s.snap.CGNATSuspected = true
	} else if active == 0 {
		s.snap.CGNATSuspected = false
	}
	if active > 0 {
		s.snap.LastSuccessAt = now
	}
	s.snap.RenewalsTotal += s.pendingRenewals
	s.snap.FailuresTotal += s.pendingFailures
	s.snap.AttemptCount += s.pendingAttempts
	s.pendingRenewals, s.pendingFailures, s.pendingAttempts = 0, 0, 0

	if s.gateway == nil && s.snap.LastError == "" {
		s.snap.LastError = "no_gateway"
	}
	return s.nextDeadlineLocked(now, next)
}

func (s *Supervisor) nextDeadlineLocked(now time.Time, next time.Time) time.Time {
	if s.gateway == nil {
		if t := now.Add(s.discoveryRetry); t.Before(next) {
			next = t
		}
	}
	if t := s.ipRefreshAt; !t.IsZero() && t.Before(next) {
		next = t
	}
	if next.Before(now) {
		next = now.Add(10 * time.Millisecond)
	}
	return next
}

func (s *Supervisor) publishScanFailure(now time.Time, category string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap.State != PortMappingStateDisabled {
		if s.gateway == nil {
			s.snap.State = PortMappingStateUnavailable
		} else if len(s.snap.Mappings) == 0 {
			s.snap.State = PortMappingStateError
		}
	}
	s.snap.LastError = category
	s.snap.UpdatedAt = now
	if category == "no_mappable_listeners" {
		s.snap.Mappings = nil
	}
}

func (s *Supervisor) setExternalIP(ip netip.Addr) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap.ExternalIP = ip
	s.currentExternalIP = ip
}

func (s *Supervisor) updateSnapshot(fn func(*PortMappingSnapshot)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(&s.snap)
}

func (s *Supervisor) forceRenewAll(now time.Time) {
	for _, rt := range s.mappings {
		rt.nextAction = now
		if !rt.mapping.LeaseExpiresAt.IsZero() {
			rt.mapping.LeaseExpiresAt = time.Time{}
		}
	}
}

// Close stops the loop and releases mappings. It is idempotent and bounded.
func (s *Supervisor) Close(ctx context.Context) error {
	if s.closed.Swap(true) {
		return nil
	}
	s.mu.Lock()
	cancel := s.runCancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}

	if s.started.Load() {
		grace := s.cfg.CloseGrace
		if ctx != nil {
			if deadline, ok := ctx.Deadline(); ok {
				if remaining := time.Until(deadline); remaining < grace {
					grace = remaining
				}
			}
		}
		if grace <= 0 {
			s.logger.Warn("port mapping supervisor stop deadline expired; skipping release")
			return nil
		}
		timer := time.NewTimer(grace)
		select {
		case <-s.done:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
			// The loop could not be stopped within the grace period (for
			// example inside a non-cancelable NAT-PMP call). Never delete
			// concurrently with an in-flight add; rely on lease expiry.
			s.logger.Warn("port mapping supervisor did not stop within grace; skipping release")
			return nil
		}
	}

	s.mu.RLock()
	gw := s.gateway
	mappings := make([]PortMapping, 0, len(s.mappings))
	for _, rt := range s.mappings {
		mappings = append(mappings, rt.mapping)
	}
	s.mu.RUnlock()
	if gw == nil || len(mappings) == 0 {
		return nil
	}

	parent := context.Background()
	if ctx != nil && ctx.Err() == nil {
		parent = ctx
	}
	total := s.cfg.ReleaseTimeout * time.Duration(len(mappings))
	if total > 10*time.Second {
		total = 10 * time.Second
	}
	if total <= 0 {
		total = 10 * time.Second
	}
	releaseCtx, cancelRelease := context.WithTimeout(parent, total)
	defer cancelRelease()

	var errs []error
	for _, m := range mappings {
		if m.State != PortMappingEntryActive || releaseCtx.Err() != nil {
			continue
		}
		callCtx, cancelCall := context.WithTimeout(releaseCtx, s.cfg.ReleaseTimeout)
		req := DeleteMappingRequest{
			Transport:    m.Target.Transport,
			InternalIP:   m.ExternalIP,
			InternalPort: m.Target.InternalPort,
			ExternalPort: m.ExternalPort,
		}
		err := gw.DeleteMapping(callCtx, req)
		cancelCall()
		switch {
		case err == nil:
		case errors.Is(err, ErrOwnershipUnsupported):
			s.logger.Warn("port mapping release unverifiable; leaving to lease",
				"transport", string(m.Target.Transport), "external_port", m.ExternalPort)
		default:
			errs = append(errs, err)
			s.logger.Warn("port mapping release failed",
				"transport", string(m.Target.Transport), "external_port", m.ExternalPort,
				"err", SanitizeErrorText(err.Error()))
		}
	}
	_ = gw.Close()
	return errors.Join(errs...)
}

func mappingKey(t PortMappingTarget) string {
	return string(t.Plane) + "/" + string(t.Transport) + "/" + itoa16(t.InternalPort)
}

func alternativePort(port uint16) uint16 {
	candidate := int(port) + 1000
	if candidate > 65535 {
		candidate = int(port) - 1000
	}
	if candidate < 1024 || candidate > 65535 || candidate == int(port) {
		return 0
	}
	return uint16(candidate)
}

func nextBackoff(current, max time.Duration) time.Duration {
	next := current * 2
	if next > max || next < current {
		return max
	}
	return next
}

func ipEqual(a, b netip.Addr) bool {
	if !a.IsValid() || !b.IsValid() {
		return false
	}
	return a.Unmap() == b.Unmap()
}
