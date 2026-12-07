package reach

import (
	"errors"
	"log/slog"
	"net/netip"
	"sort"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// AcceptObserver is the Milestone 16.1 public BT TCP accept trace contract,
// satisfied by *data.BTListenerTrace.
type AcceptObserver interface {
	AcceptsSince(since time.Time) []data.BTListenerAccept
}

// Config configures the reachability self-test service. Zero values receive
// production defaults; hermetic tests compress the timings and may inject a
// custom dialer factory.
type Config struct {
	Host        *control.Host
	Identity    *ppcrypto.Identity
	PortMapping ppnet.PortMappingProvider
	Accepts     AcceptObserver
	Logger      *slog.Logger
	Now         func() time.Time

	// ProberEnabled registers the /peerpolis/reach/1.0.0 server handler. It is
	// false only when reachability is forced private.
	ProberEnabled bool

	// Test seams and tunables (production defaults via applyDefaults).
	Cooldown          time.Duration
	Timeout           time.Duration
	HandshakeTimeout  time.Duration
	DialTimeout       time.Duration
	ResultHoldTimeout time.Duration
	// CorroborationWindow bounds how long the requester waits for its own swarm
	// or BT listener to record the prober's inbound effect after the prober
	// reported success. Registration can lag the prober's Connect by scheduler
	// ticks (much more under -race and full-suite load), so a fixed short window
	// caused false "corroboration_failed" verdicts.
	CorroborationWindow     time.Duration
	MaxConcurrentProbes     int
	MaxConcurrentPerPeer    int
	ProberRequestsPerMinute int
	ProberPerPeerPerMinute  int
	AllowNonGlobalForTests  bool
	DialerFactory           ProbeDialerFactory
}

func (c *Config) applyDefaults() {
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Cooldown <= 0 {
		c.Cooldown = ppnet.DefaultReachabilityCooldown
	}
	if c.Timeout <= 0 {
		c.Timeout = ppnet.DefaultReachabilityTimeout
	}
	if c.HandshakeTimeout <= 0 {
		c.HandshakeTimeout = 5 * time.Second
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 5 * time.Second
	}
	if c.ResultHoldTimeout <= 0 {
		c.ResultHoldTimeout = 2 * time.Second
	}
	if c.CorroborationWindow <= 0 {
		c.CorroborationWindow = 3 * time.Second
	}
	if c.MaxConcurrentProbes <= 0 {
		c.MaxConcurrentProbes = 8
	}
	if c.MaxConcurrentPerPeer <= 0 {
		c.MaxConcurrentPerPeer = 1
	}
	if c.ProberRequestsPerMinute <= 0 {
		c.ProberRequestsPerMinute = 30
	}
	if c.ProberPerPeerPerMinute <= 0 {
		c.ProberPerPeerPerMinute = 4
	}
}

// Service owns the Milestone 16.1 self-test: the requester coordinator, the
// prober stream handler, the bounded last-result store and the metrics.
type Service struct {
	cfg         Config
	now         func() time.Time
	logger      *slog.Logger
	host        *control.Host
	identity    *ppcrypto.Identity
	portMapping ppnet.PortMappingProvider
	accepts     AcceptObserver
	prober      *prober

	runMu       sync.Mutex
	running     bool
	lastAttempt time.Time
	lastResult  *ppnet.ReachabilityTestResult

	metricsMu sync.Mutex
	metrics   ppnet.ReachabilityMetrics

	connMu     sync.Mutex
	connEvents []inboundConnEvent
	connNotify *network.NotifyBundle
}

// inboundConnEvent records one observed inbound libp2p connection. Corroboration
// must rely on this accept-time evidence instead of polling live connections: a
// prober may close its ephemeral host as soon as it reports, and under load the
// connection could disappear before a later poll sees it.
type inboundConnEvent struct {
	peer      peer.ID
	localPort uint16
	opened    time.Time
}

// New constructs the service. It performs no network I/O; Start must be called
// to register the prober handler.
func New(cfg Config) (*Service, error) {
	if cfg.Host == nil {
		return nil, errors.New("reach: host is required")
	}
	if cfg.Identity == nil {
		return nil, errors.New("reach: identity is required")
	}
	if cfg.PortMapping == nil {
		return nil, errors.New("reach: port mapping provider is required")
	}
	cfg.applyDefaults()
	if cfg.DialerFactory == nil {
		cfg.DialerFactory = newEphemeralDialerFactory(cfg.Host, cfg.DialTimeout)
	}
	s := &Service{
		cfg:         cfg,
		now:         cfg.Now,
		logger:      cfg.Logger,
		host:        cfg.Host,
		identity:    cfg.Identity,
		portMapping: cfg.PortMapping,
		accepts:     cfg.Accepts,
	}
	s.metrics = ppnet.ReachabilityMetrics{
		VerdictTotals:        make(map[string]uint64),
		ProberRequestTotals:  make(map[string]uint64),
		DurationBucketCounts: make([]uint64, len(ppnet.ReachabilityDurationBucketBounds)+1),
	}
	s.prober = newProber(s)
	s.observeInboundConns()
	return s, nil
}

// Start registers the prober stream handler when enabled.
func (s *Service) Start() {
	if s == nil || s.host == nil || s.host.Raw() == nil {
		return
	}
	if s.cfg.ProberEnabled {
		s.host.Raw().SetStreamHandler(ProtocolID, s.prober.handleStream)
	}
}

// Close unregisters the handler and cancels any in-flight dial resources. The
// service owns no persistent resources.
func (s *Service) Close() error {
	if s == nil {
		return nil
	}
	if s.host != nil && s.host.Raw() != nil {
		s.host.Raw().RemoveStreamHandler(ProtocolID)
	}
	if s.prober != nil {
		s.prober.close()
	}
	if s.connNotify != nil && s.host != nil && s.host.Raw() != nil {
		s.host.Raw().Network().StopNotify(s.connNotify)
	}
	return nil
}

// observeInboundConns registers a notifiee that records every inbound connection
// at accept time, bounded to the most recent entries.
func (s *Service) observeInboundConns() {
	if s == nil || s.host == nil || s.host.Raw() == nil {
		return
	}
	s.connNotify = &network.NotifyBundle{
		ConnectedF: func(_ network.Network, conn network.Conn) {
			if conn == nil || conn.Stat().Direction != network.DirInbound {
				return
			}
			port, ok := portFromMultiaddr(conn.LocalMultiaddr())
			if !ok {
				return
			}
			s.connMu.Lock()
			s.connEvents = append(s.connEvents, inboundConnEvent{
				peer:      conn.RemotePeer(),
				localPort: port,
				opened:    conn.Stat().Opened,
			})
			if len(s.connEvents) > 128 {
				s.connEvents = append([]inboundConnEvent(nil), s.connEvents[len(s.connEvents)-128:]...)
			}
			s.connMu.Unlock()
		},
	}
	s.host.Raw().Network().Notify(s.connNotify)
}

// ProtocolID returns the registered stream protocol (test/telemetry helper).
func (s *Service) ProtocolID() protocol.ID { return ProtocolID }

// Supported reports that this daemon implements the self-test contract.
func (s *Service) Supported() bool { return s != nil }

// PortReachabilityTestSnapshot returns the last executed result (if any) and
// the bounded verdict counters for diagnostics. The returned result is a copy
// safe to read concurrently.
func (s *Service) PortReachabilityTestSnapshot() (*ppnet.ReachabilityTestResult, map[string]uint64) {
	if s == nil {
		return nil, nil
	}
	s.runMu.Lock()
	last := s.lastResult
	var result *ppnet.ReachabilityTestResult
	if last != nil {
		copied := *last
		copied.Targets = append([]ppnet.ReachabilityTargetResult(nil), last.Targets...)
		result = &copied
	}
	s.runMu.Unlock()

	s.metricsMu.Lock()
	totals := make(map[string]uint64, len(s.metrics.VerdictTotals))
	for k, v := range s.metrics.VerdictTotals {
		totals[k] = v
	}
	s.metricsMu.Unlock()
	return result, totals
}

// PortReachabilityMetrics returns the bounded metrics projection.
func (s *Service) PortReachabilityMetrics() ppnet.ReachabilityMetrics {
	if s == nil {
		return ppnet.ReachabilityMetrics{}
	}
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	out := ppnet.ReachabilityMetrics{
		VerdictTotals:        make(map[string]uint64, len(s.metrics.VerdictTotals)),
		ProberRequestTotals:  make(map[string]uint64, len(s.metrics.ProberRequestTotals)),
		DurationCount:        s.metrics.DurationCount,
		DurationSumSeconds:   s.metrics.DurationSumSeconds,
		DurationBucketCounts: append([]uint64(nil), s.metrics.DurationBucketCounts...),
	}
	for k, v := range s.metrics.VerdictTotals {
		out.VerdictTotals[k] = v
	}
	for k, v := range s.metrics.ProberRequestTotals {
		out.ProberRequestTotals[k] = v
	}
	return out
}

func (s *Service) recordMetrics(verdict ppnet.ReachabilityTestVerdict, elapsed time.Duration) {
	seconds := elapsed.Seconds()
	if seconds < 0 {
		seconds = 0
	}
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	if s.metrics.VerdictTotals == nil {
		s.metrics.VerdictTotals = make(map[string]uint64)
	}
	s.metrics.VerdictTotals[string(verdict)]++
	s.metrics.DurationCount++
	s.metrics.DurationSumSeconds += seconds
	for i, bound := range ppnet.ReachabilityDurationBucketBounds {
		if seconds <= bound {
			s.metrics.DurationBucketCounts[i]++
			return
		}
	}
	s.metrics.DurationBucketCounts[len(ppnet.ReachabilityDurationBucketBounds)]++
}

func (s *Service) recordProberRequest(result string) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	if s.metrics.ProberRequestTotals == nil {
		s.metrics.ProberRequestTotals = make(map[string]uint64)
	}
	s.metrics.ProberRequestTotals[result]++
}

// proberCandidate is one authenticated peer that can act as an external prober.
type proberCandidate struct {
	peerID peer.ID
	ip     netip.Addr
}

func (s *Service) selectProber() (proberCandidate, bool) {
	if s.host == nil || s.host.Raw() == nil {
		return proberCandidate{}, false
	}
	entries := s.host.ConnectionSnapshots()
	candidates := make([]proberCandidate, 0, len(entries))
	for _, entry := range entries {
		if entry.UserID == "" || entry.Relayed || entry.Limited {
			continue
		}
		pid, err := peer.Decode(entry.PeerID)
		if err != nil {
			continue
		}
		if pid == s.host.PeerID() {
			continue
		}
		supported, err := s.host.Raw().Peerstore().SupportsProtocols(pid, ProtocolID)
		if err != nil || len(supported) == 0 {
			continue
		}
		ip, ok := s.proberObservedIP(pid)
		if !ok {
			continue // no direct address: cannot bind the BT accept correlation
		}
		candidates = append(candidates, proberCandidate{peerID: pid, ip: ip})
	}
	if len(candidates) == 0 {
		return proberCandidate{}, false
	}
	// Deterministic choice: smallest peer ID string.
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].peerID.String() < candidates[j].peerID.String()
	})
	return candidates[0], true
}

// proberObservedIP returns the first IPv4 address observed on a direct
// connection to pid. Relayed/limited connections are rejected by selection.
func (s *Service) proberObservedIP(pid peer.ID) (netip.Addr, bool) {
	for _, conn := range s.host.Raw().Network().ConnsToPeer(pid) {
		if conn == nil || conn.Stat().Limited {
			continue
		}
		if ip, ok := ipv4FromMultiaddr(conn.RemoteMultiaddr()); ok {
			return ip, true
		}
	}
	return netip.Addr{}, false
}
