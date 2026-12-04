package network

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/autorelay"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	circuitpb "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
	circuitrelay "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	"github.com/libp2p/go-libp2p/p2p/protocol/holepunch"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// RelayDHTProtocolPrefix matches PeerPolis Kademlia DHT namespace (internal/control.DHTProtocolPrefix).
	RelayDHTProtocolPrefix protocol.ID = "/peerpolis"

	// DefaultRelayMaxReservations caps concurrent Circuit Relay v2 reservations on peerpolis-relay.
	DefaultRelayMaxReservations = 128
	// DefaultRelayMaxCircuits caps concurrent relayed circuits per peer on peerpolis-relay.
	DefaultRelayMaxCircuits = 16
	// DefaultRelayMaxReservationsPerPeer caps concurrent reservations per peer ID.
	DefaultRelayMaxReservationsPerPeer = 2
	// DefaultRelayMaxReservationsPerIP caps concurrent reservations per IP address.
	DefaultRelayMaxReservationsPerIP = 8
	// DefaultRelayMaxReservationsPerASN caps concurrent reservations per ASN.
	DefaultRelayMaxReservationsPerASN = 32
	// DefaultRelayReservationTTL is the Circuit Relay v2 reservation duration.
	DefaultRelayReservationTTL = time.Hour
	// DefaultRelayCircuitDuration caps how long a single relayed circuit stays open.
	DefaultRelayCircuitDuration = 2 * time.Minute
	// DefaultRelayCircuitDataBytes caps bytes relayed per direction on a single circuit (2 MiB).
	DefaultRelayCircuitDataBytes int64 = 2 * 1024 * 1024

	defaultRelayRefreshCheckInterval = 30 * time.Second
	relayReserveTimeout              = 10 * time.Second
)

// ReachabilityMode optionally overrides automatic AutoNAT reachability detection.
type ReachabilityMode int

const (
	ReachabilityAuto ReachabilityMode = iota
	ReachabilityPublic
	ReachabilityPrivate
)

// NATConfig configures go-libp2p AutoNAT v2, Circuit Relay v2 client/static reservations, and DCUtR hole punching.
type NATConfig struct {
	EnableNAT         bool
	RelayAddrs        []string
	ForceReachability ReachabilityMode
	Logger            *slog.Logger
}

// NATTelemetry captures live NAT reachability, active Circuit Relay v2 addresses,
// DCUtR metrics, and Milestone 16 port-mapping/reachability diagnostics.
type NATTelemetry struct {
	Reachability         pbv1.NATReachability
	ActiveRelayAddrs     []string
	DCUtRUpgradesTotal   uint64
	DCUtRAttemptsTotal   uint64
	DCUtRFailuresTotal   uint64
	PortMapping          PortMappingSnapshot
	InternetReachability InternetReachability
	InternetReachable    bool
	ReachabilityForced   bool
}

// HolePunchTracker implements holepunch.EventTracer to count DCUtR direct-connection upgrades.
type HolePunchTracker struct {
	upgrades atomic.Uint64
	attempts atomic.Uint64
	failures atomic.Uint64
}

var _ holepunch.EventTracer = (*HolePunchTracker)(nil)

// NewHolePunchTracker creates an atomic DCUtR hole-punch event tracker.
func NewHolePunchTracker() *HolePunchTracker {
	return &HolePunchTracker{}
}

// Trace records DCUtR hole-punching lifecycle events emitted by go-libp2p.
func (t *HolePunchTracker) Trace(evt *holepunch.Event) {
	if t == nil || evt == nil {
		return
	}
	switch evt.Type {
	case holepunch.StartHolePunchEvtT:
		t.attempts.Add(1)
	case holepunch.EndHolePunchEvtT:
		if e, ok := evt.Evt.(*holepunch.EndHolePunchEvt); ok {
			if e.Success {
				t.upgrades.Add(1)
			} else {
				t.failures.Add(1)
			}
		}
	case holepunch.DirectDialEvtT:
		if e, ok := evt.Evt.(*holepunch.DirectDialEvt); ok && e.Success {
			t.upgrades.Add(1)
		}
	}
}

// UpgradesTotal returns the total number of successful DCUtR upgrades to direct connections.
func (t *HolePunchTracker) UpgradesTotal() uint64 {
	if t == nil {
		return 0
	}
	return t.upgrades.Load()
}

// AttemptsTotal returns the total number of DCUtR hole-punching sessions started.
func (t *HolePunchTracker) AttemptsTotal() uint64 {
	if t == nil {
		return 0
	}
	return t.attempts.Load()
}

// FailuresTotal returns the total number of failed DCUtR hole-punching attempts.
func (t *HolePunchTracker) FailuresTotal() uint64 {
	if t == nil {
		return 0
	}
	return t.failures.Load()
}

// ParsePeerAddrInfos parses a slice of /p2p/<PeerID> multiaddrs into peer.AddrInfo structs.
// Invalid entries are skipped and logged when logger is non-nil.
func ParsePeerAddrInfos(addrs []string, logger *slog.Logger) []peer.AddrInfo {
	byID := make(map[peer.ID][]ma.Multiaddr)
	order := make([]peer.ID, 0, len(addrs))
	for _, raw := range addrs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		maddr, err := ma.NewMultiaddr(trimmed)
		if err != nil {
			if logger != nil {
				logger.Warn("ignoring invalid relay/bootstrap multiaddr", "addr", trimmed, "err", err)
			}
			continue
		}
		ai, err := peer.AddrInfoFromP2pAddr(maddr)
		if err != nil {
			if logger != nil {
				logger.Warn("ignoring multiaddr without /p2p peer id", "addr", trimmed, "err", err)
			}
			continue
		}
		if _, exists := byID[ai.ID]; !exists {
			order = append(order, ai.ID)
		}
		byID[ai.ID] = append(byID[ai.ID], ai.Addrs...)
	}

	out := make([]peer.AddrInfo, 0, len(order))
	for _, pid := range order {
		out = append(out, peer.AddrInfo{ID: pid, Addrs: byID[pid]})
	}
	return out
}

// BuildLibp2pNATOptions constructs go-libp2p options for Circuit Relay v2, AutoNAT v2,
// AutoRelay with static relays, and DCUtR hole punching.
//
// Do not add libp2p.NATPortMap() or libp2p.NATManager() here: the unified
// portmapping supervisor owns every mapping (libp2p TCP/QUIC + public BT) so
// there is exactly one renewal, status, and release authority.
func BuildLibp2pNATOptions(cfg NATConfig) ([]libp2p.Option, *HolePunchTracker, []peer.AddrInfo) {
	tracker := NewHolePunchTracker()
	staticRelays := ParsePeerAddrInfos(cfg.RelayAddrs, cfg.Logger)

	if !cfg.EnableNAT && len(staticRelays) == 0 && cfg.ForceReachability == ReachabilityAuto {
		return nil, tracker, nil
	}

	opts := []libp2p.Option{
		libp2p.EnableRelay(),
		libp2p.EnableAutoNATv2(),
		libp2p.EnableNATService(),
		libp2p.EnableHolePunching(holepunch.WithTracer(tracker)),
	}

	if len(staticRelays) > 0 {
		opts = append(opts, libp2p.EnableAutoRelayWithStaticRelays(
			staticRelays,
			autorelay.WithBootDelay(0),
			autorelay.WithMinInterval(5*time.Second),
			autorelay.WithBackoff(15*time.Second),
		))
	}

	switch cfg.ForceReachability {
	case ReachabilityPublic:
		opts = append(opts, libp2p.ForceReachabilityPublic())
	case ReachabilityPrivate:
		opts = append(opts, libp2p.ForceReachabilityPrivate())
	}

	return opts, tracker, staticRelays
}

type staticReservation struct {
	relayID      peer.ID
	circuitAddrs []string
	expiration   time.Time
}

// NATRelayManager tracks AutoNAT v2 reachability transitions, maintains Circuit Relay v2
// reservations against configured static relays, and exposes live NAT/DCUtR telemetry.
type NATRelayManager struct {
	host         host.Host
	tracker      *HolePunchTracker
	staticRelays []peer.AddrInfo
	logger       *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	sub    event.Subscription

	mu                 sync.RWMutex
	rawReachability    libp2pnet.Reachability
	autoRelayAddrs     []string
	hostCircuitAddrs   []string
	staticReservations map[peer.ID]staticReservation
	closed             bool
}

// NewNATRelayManager attaches event-bus telemetry tracking and static relay reservation
// management to h. Call Close() during host shutdown.
func NewNATRelayManager(h host.Host, tracker *HolePunchTracker, staticRelays []peer.AddrInfo, cfg NATConfig) (*NATRelayManager, error) {
	if h == nil {
		return nil, errors.New("new nat relay manager: nil host")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if tracker == nil {
		tracker = NewHolePunchTracker()
	}

	sub, err := h.EventBus().Subscribe([]any{
		new(event.EvtLocalReachabilityChanged),
		new(event.EvtAutoRelayAddrsUpdated),
		new(event.EvtLocalAddressesUpdated),
	})
	if err != nil {
		return nil, fmt.Errorf("new nat relay manager: subscribe event bus: %w", err)
	}

	initialReach := libp2pnet.ReachabilityUnknown
	switch cfg.ForceReachability {
	case ReachabilityPublic:
		initialReach = libp2pnet.ReachabilityPublic
	case ReachabilityPrivate:
		initialReach = libp2pnet.ReachabilityPrivate
	}

	mctx, cancel := context.WithCancel(context.Background())
	m := &NATRelayManager{
		host:               h,
		tracker:            tracker,
		staticRelays:       append([]peer.AddrInfo(nil), staticRelays...),
		logger:             logger,
		ctx:                mctx,
		cancel:             cancel,
		sub:                sub,
		rawReachability:    initialReach,
		staticReservations: make(map[peer.ID]staticReservation),
	}

	m.wg.Add(1)
	go m.eventLoop()

	if len(m.staticRelays) > 0 {
		m.wg.Add(1)
		go m.reservationLoop()
	}

	return m, nil
}

func (m *NATRelayManager) eventLoop() {
	defer m.wg.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		case raw, ok := <-m.sub.Out():
			if !ok {
				return
			}
			switch ev := raw.(type) {
			case event.EvtLocalReachabilityChanged:
				m.mu.Lock()
				m.rawReachability = ev.Reachability
				m.mu.Unlock()
				m.logger.Info("nat reachability updated", "reachability", ev.Reachability.String())

			case event.EvtAutoRelayAddrsUpdated:
				addrs := formatCircuitAddrs(ev.RelayAddrs, m.host.ID())
				m.mu.Lock()
				m.autoRelayAddrs = addrs
				m.mu.Unlock()

			case event.EvtLocalAddressesUpdated:
				var circuitAddrs []ma.Multiaddr
				for _, u := range ev.Current {
					if u.Address != nil && isCircuitAddr(u.Address) {
						circuitAddrs = append(circuitAddrs, u.Address)
					}
				}
				formatted := formatCircuitAddrs(circuitAddrs, m.host.ID())
				m.mu.Lock()
				m.hostCircuitAddrs = formatted
				m.mu.Unlock()
			}
		}
	}
}

func (m *NATRelayManager) reservationLoop() {
	defer m.wg.Done()

	// Attempt immediate reservation on startup.
	_ = m.ReserveStaticRelays(m.ctx)

	ticker := time.NewTicker(defaultRelayRefreshCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.refreshExpiringReservations(m.ctx)
		}
	}
}

// ReserveStaticRelays connects to every configured static relay and obtains a Circuit Relay v2
// reservation slot, returning the number of active reservations acquired.
func (m *NATRelayManager) ReserveStaticRelays(ctx context.Context) int {
	if m == nil || len(m.staticRelays) == 0 {
		return 0
	}
	acquired := 0
	for _, ai := range m.staticRelays {
		if ctx.Err() != nil {
			break
		}
		if ai.ID == m.host.ID() {
			continue
		}
		if err := m.reserveOneRelay(ctx, ai); err != nil {
			m.logger.Debug("static relay reservation attempt failed",
				"relay_peer_id", ai.ID.String(),
				"err", err,
			)
			continue
		}
		acquired++
	}
	return acquired
}

func (m *NATRelayManager) refreshExpiringReservations(ctx context.Context) {
	now := time.Now()
	for _, ai := range m.staticRelays {
		if ctx.Err() != nil {
			return
		}
		if ai.ID == m.host.ID() {
			continue
		}
		m.mu.RLock()
		rsvp, ok := m.staticReservations[ai.ID]
		m.mu.RUnlock()
		// Renew when missing or within 5 minutes of expiration.
		if ok && now.Add(5*time.Minute).Before(rsvp.expiration) && len(m.host.Network().ConnsToPeer(ai.ID)) > 0 {
			continue
		}
		if err := m.reserveOneRelay(ctx, ai); err != nil {
			m.logger.Debug("static relay reservation renewal failed",
				"relay_peer_id", ai.ID.String(),
				"err", err,
			)
		}
	}
}

func (m *NATRelayManager) reserveOneRelay(ctx context.Context, ai peer.AddrInfo) error {
	rctx, cancel := context.WithTimeout(ctx, relayReserveTimeout)
	defer cancel()

	if err := m.host.Connect(rctx, ai); err != nil {
		return fmt.Errorf("connect relay %s: %w", ai.ID.String(), err)
	}
	rsvp, err := circuitclient.Reserve(rctx, m.host, ai)
	if err != nil {
		return fmt.Errorf("reserve slot on relay %s: %w", ai.ID.String(), err)
	}

	circuitAddrs := buildCircuitAddrsFromReservation(ai, rsvp, m.host.ID())

	m.mu.Lock()
	m.staticReservations[ai.ID] = staticReservation{
		relayID:      ai.ID,
		circuitAddrs: circuitAddrs,
		expiration:   rsvp.Expiration,
	}
	m.mu.Unlock()

	m.logger.Info("acquired circuit relay v2 reservation",
		"relay_peer_id", ai.ID.String(),
		"circuit_addrs", circuitAddrs,
		"expires_at", rsvp.Expiration.UTC().Format(time.RFC3339),
	)
	return nil
}

// Snapshot returns a consistent point-in-time snapshot of NAT reachability, active relay circuit
// multiaddrs, and DCUtR hole-punching telemetry.
func (m *NATRelayManager) Snapshot() NATTelemetry {
	if m == nil {
		return NATTelemetry{Reachability: pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN}
	}

	now := time.Now()
	m.mu.RLock()
	rawReach := m.rawReachability
	addrSet := make(map[string]struct{})
	for _, a := range m.autoRelayAddrs {
		addrSet[a] = struct{}{}
	}
	for _, a := range m.hostCircuitAddrs {
		addrSet[a] = struct{}{}
	}
	for _, rsvp := range m.staticReservations {
		if now.Before(rsvp.expiration) {
			for _, a := range rsvp.circuitAddrs {
				addrSet[a] = struct{}{}
			}
		}
	}
	m.mu.RUnlock()

	// Also inspect live host listen addresses in case AutoRelay updated them without a cached event.
	for _, a := range m.host.Addrs() {
		if isCircuitAddr(a) {
			addrSet[ensureP2PSuffix(a.String(), m.host.ID())] = struct{}{}
		}
	}

	relayAddrs := make([]string, 0, len(addrSet))
	for a := range addrSet {
		relayAddrs = append(relayAddrs, a)
	}
	sort.Strings(relayAddrs)

	var reach pbv1.NATReachability
	switch {
	case rawReach == libp2pnet.ReachabilityPublic:
		reach = pbv1.NATReachability_NAT_REACHABILITY_PUBLIC
	case len(relayAddrs) > 0:
		reach = pbv1.NATReachability_NAT_REACHABILITY_RELAYED
	case rawReach == libp2pnet.ReachabilityPrivate:
		reach = pbv1.NATReachability_NAT_REACHABILITY_PRIVATE
	default:
		reach = pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN
	}

	return NATTelemetry{
		Reachability:       reach,
		ActiveRelayAddrs:   relayAddrs,
		DCUtRUpgradesTotal: m.tracker.UpgradesTotal(),
		DCUtRAttemptsTotal: m.tracker.AttemptsTotal(),
		DCUtRFailuresTotal: m.tracker.FailuresTotal(),
	}
}

// Close shuts down event subscriptions and static relay renewal goroutines cleanly.
func (m *NATRelayManager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.mu.Unlock()

	m.cancel()
	var err error
	if m.sub != nil {
		err = m.sub.Close()
	}
	m.wg.Wait()
	return err
}

func isCircuitAddr(a ma.Multiaddr) bool {
	if a == nil {
		return false
	}
	_, err := a.ValueForProtocol(ma.P_CIRCUIT)
	return err == nil
}

func ensureP2PSuffix(addrStr string, selfID peer.ID) string {
	suffix := "/p2p/" + selfID.String()
	if strings.HasSuffix(addrStr, suffix) {
		return addrStr
	}
	return addrStr + suffix
}

func formatCircuitAddrs(addrs []ma.Multiaddr, selfID peer.ID) []string {
	seen := make(map[string]struct{}, len(addrs))
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if a == nil {
			continue
		}
		s := ensureP2PSuffix(a.String(), selfID)
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func buildCircuitAddrsFromReservation(relayAI peer.AddrInfo, rsvp *circuitclient.Reservation, selfID peer.ID) []string {
	baseAddrs := rsvp.Addrs
	if len(baseAddrs) == 0 {
		baseAddrs = relayAI.Addrs
	}
	relaySuffix := "/p2p/" + relayAI.ID.String()
	circuitTail := "/p2p-circuit/p2p/" + selfID.String()

	seen := make(map[string]struct{}, len(baseAddrs))
	out := make([]string, 0, len(baseAddrs))
	for _, a := range baseAddrs {
		if a == nil {
			continue
		}
		s := a.String()
		if !strings.Contains(s, relaySuffix) {
			s += relaySuffix
		}
		if !strings.Contains(s, "/p2p-circuit") {
			s += circuitTail
		} else {
			s = ensureP2PSuffix(s, selfID)
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// =========================================================================
// Dedicated Circuit Relay v2 + AutoNAT + DHT Bootstrap Server (peerpolis-relay)
// =========================================================================

// RelayServerConfig configures the standalone pure-Go Circuit Relay v2 + AutoNAT + DHT server.
type RelayServerConfig struct {
	ListenAddrs            []string
	IdentityKeyPath        string
	BootstrapPeers         []string
	MaxReservations        int
	MaxCircuits            int
	MaxReservationsPerPeer int
	MaxReservationsPerIP   int
	MaxReservationsPerASN  int
	ReservationTTL         time.Duration
	CircuitDuration        time.Duration
	CircuitDataBytes       int64
	DisableDHT             bool
	AllowPrivateAddrs      bool
	Logger                 *slog.Logger
}

// RelayServerStats summarizes live reservation, circuit, and DHT health for peerpolis-relay.
type RelayServerStats struct {
	PeerID               string
	ListenAddrs          []string
	ConnectedPeers       int
	DHTRoutingTableSize  int
	ActiveReservations   int64
	TotalReservations    uint64
	RejectedReservations uint64
	ActiveCircuits       int64
	TotalCircuits        uint64
	RejectedCircuits     uint64
	BytesRelayedTotal    uint64
}

type relayMetricsTracker struct {
	activeReservations   atomic.Int64
	totalReservations    atomic.Uint64
	rejectedReservations atomic.Uint64
	activeCircuits       atomic.Int64
	totalCircuits        atomic.Uint64
	rejectedCircuits     atomic.Uint64
	bytesTransferred     atomic.Uint64
}

var _ circuitrelay.MetricsTracer = (*relayMetricsTracker)(nil)

func (t *relayMetricsTracker) RelayStatus(bool) {}

func (t *relayMetricsTracker) ConnectionOpened() {
	t.activeCircuits.Add(1)
	t.totalCircuits.Add(1)
}

func (t *relayMetricsTracker) ConnectionClosed(time.Duration) {
	if t.activeCircuits.Add(-1) < 0 {
		t.activeCircuits.Store(0)
	}
}

func (t *relayMetricsTracker) ConnectionRequestHandled(st circuitpb.Status) {
	if st != circuitpb.Status_OK {
		t.rejectedCircuits.Add(1)
	}
}

func (t *relayMetricsTracker) ReservationAllowed(isRenewal bool) {
	if !isRenewal {
		t.activeReservations.Add(1)
	}
	t.totalReservations.Add(1)
}

func (t *relayMetricsTracker) ReservationClosed(cnt int) {
	if t.activeReservations.Add(-int64(cnt)) < 0 {
		t.activeReservations.Store(0)
	}
}

func (t *relayMetricsTracker) ReservationRequestHandled(st circuitpb.Status) {
	if st != circuitpb.Status_OK {
		t.rejectedReservations.Add(1)
	}
}

func (t *relayMetricsTracker) BytesTransferred(cnt int) {
	if cnt > 0 {
		t.bytesTransferred.Add(uint64(cnt))
	}
}

// RelayServer runs a reservation-capped Circuit Relay v2 + AutoNAT v2 + Kademlia DHT bootstrapper.
type RelayServer struct {
	host    host.Host
	relay   *circuitrelay.Relay
	kadDHT  *dht.IpfsDHT
	metrics *relayMetricsTracker
	logger  *slog.Logger

	mu     sync.Mutex
	closed bool
}

// NewRelayServer initializes and starts a pure-Go reservation-capped Circuit Relay v2 server.
func NewRelayServer(ctx context.Context, cfg RelayServerConfig) (*RelayServer, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	privKey, err := loadOrCreateRelayKey(cfg.IdentityKeyPath)
	if err != nil {
		return nil, fmt.Errorf("new relay server: identity key: %w", err)
	}

	listenAddrs := cfg.ListenAddrs
	if len(listenAddrs) == 0 {
		listenAddrs = []string{
			"/ip4/0.0.0.0/udp/4001/quic-v1",
			"/ip4/0.0.0.0/tcp/4001",
		}
	}

	opts := []libp2p.Option{
		libp2p.Identity(privKey),
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Transport(libp2pquic.NewTransport),
		libp2p.Transport(tcp.NewTCPTransport),
		libp2p.Security(noise.ID, noise.New),
		libp2p.Muxer(yamux.ID, yamux.DefaultTransport),
		libp2p.EnableAutoNATv2(),
		libp2p.EnableNATService(),
		libp2p.ForceReachabilityPublic(),
	}

	h, err := libp2p.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("new relay server: create libp2p host: %w", err)
	}

	rc := buildRelayResources(cfg)
	tracker := &relayMetricsTracker{}
	relayOpts := []circuitrelay.Option{
		circuitrelay.WithResources(rc),
		circuitrelay.WithMetricsTracer(tracker),
	}
	if cfg.AllowPrivateAddrs {
		relayOpts = append(relayOpts, circuitrelay.WithReservationAddressFilter(func(ma.Multiaddr) bool {
			return true
		}))
	}

	rsvc, err := circuitrelay.New(h, relayOpts...)
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("new relay server: start circuit relay v2: %w", err)
	}

	var kad *dht.IpfsDHT
	if !cfg.DisableDHT {
		bootstrapInfos := ParsePeerAddrInfos(cfg.BootstrapPeers, logger)
		dhtOpts := []dht.Option{
			dht.ProtocolPrefix(RelayDHTProtocolPrefix),
			dht.Mode(dht.ModeServer),
		}
		if len(bootstrapInfos) > 0 {
			dhtOpts = append(dhtOpts, dht.BootstrapPeers(bootstrapInfos...))
		}
		kad, err = dht.New(h, dhtOpts...)
		if err != nil {
			_ = rsvc.Close()
			_ = h.Close()
			return nil, fmt.Errorf("new relay server: start kademlia dht: %w", err)
		}
		if berr := kad.Bootstrap(ctx); berr != nil {
			logger.Warn("relay kademlia dht bootstrap returned error", "err", berr)
		}
	}

	srv := &RelayServer{
		host:    h,
		relay:   rsvc,
		kadDHT:  kad,
		metrics: tracker,
		logger:  logger,
	}

	logger.Info("peerpolis relay server started",
		"peer_id", h.ID().String(),
		"addrs", srv.FullAddrs(),
		"max_reservations", rc.MaxReservations,
		"max_circuits", rc.MaxCircuits,
		"circuit_data_bytes", rc.Limit.Data,
		"circuit_duration", rc.Limit.Duration.String(),
	)
	return srv, nil
}

func buildRelayResources(cfg RelayServerConfig) circuitrelay.Resources {
	rc := circuitrelay.DefaultResources()
	rc.MaxReservations = DefaultRelayMaxReservations
	if cfg.MaxReservations > 0 {
		rc.MaxReservations = cfg.MaxReservations
	}
	rc.MaxCircuits = DefaultRelayMaxCircuits
	if cfg.MaxCircuits > 0 {
		rc.MaxCircuits = cfg.MaxCircuits
	}
	rc.MaxReservationsPerPeer = DefaultRelayMaxReservationsPerPeer
	if cfg.MaxReservationsPerPeer > 0 {
		rc.MaxReservationsPerPeer = cfg.MaxReservationsPerPeer
	}
	rc.MaxReservationsPerIP = DefaultRelayMaxReservationsPerIP
	if cfg.MaxReservationsPerIP > 0 {
		rc.MaxReservationsPerIP = cfg.MaxReservationsPerIP
	}
	rc.MaxReservationsPerASN = DefaultRelayMaxReservationsPerASN
	if cfg.MaxReservationsPerASN > 0 {
		rc.MaxReservationsPerASN = cfg.MaxReservationsPerASN
	}
	rc.ReservationTTL = DefaultRelayReservationTTL
	if cfg.ReservationTTL > 0 {
		rc.ReservationTTL = cfg.ReservationTTL
	}
	dur := DefaultRelayCircuitDuration
	if cfg.CircuitDuration > 0 {
		dur = cfg.CircuitDuration
	}
	dataCap := DefaultRelayCircuitDataBytes
	if cfg.CircuitDataBytes > 0 {
		dataCap = cfg.CircuitDataBytes
	}
	rc.Limit = &circuitrelay.RelayLimit{
		Duration: dur,
		Data:     dataCap,
	}
	return rc
}

func loadOrCreateRelayKey(path string) (libp2pcrypto.PrivKey, error) {
	if strings.TrimSpace(path) == "" {
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("generate ephemeral ed25519 key: %w", err)
		}
		return libp2pcrypto.UnmarshalEd25519PrivateKey(priv)
	}

	raw, err := os.ReadFile(path)
	if err == nil {
		if len(raw) == ed25519.SeedSize {
			return libp2pcrypto.UnmarshalEd25519PrivateKey(ed25519.NewKeyFromSeed(raw))
		}
		if len(raw) == ed25519.PrivateKeySize {
			return libp2pcrypto.UnmarshalEd25519PrivateKey(raw)
		}
		return libp2pcrypto.UnmarshalPrivateKey(raw)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read relay key %q: %w", path, err)
	}

	if mkErr := os.MkdirAll(filepath.Dir(path), 0o700); mkErr != nil {
		return nil, fmt.Errorf("create relay key dir: %w", mkErr)
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate ed25519 relay key: %w", err)
	}
	if werr := os.WriteFile(path, priv.Seed(), 0o600); werr != nil {
		return nil, fmt.Errorf("write relay key %q: %w", path, werr)
	}
	return libp2pcrypto.UnmarshalEd25519PrivateKey(priv)
}

// Host returns the underlying libp2p host of the relay server.
func (s *RelayServer) Host() host.Host {
	return s.host
}

// PeerID returns the relay server's libp2p PeerID.
func (s *RelayServer) PeerID() peer.ID {
	return s.host.ID()
}

// FullAddrs returns all listen multiaddrs suffixed with /p2p/<PeerID>.
func (s *RelayServer) FullAddrs() []string {
	addrs := s.host.Addrs()
	out := make([]string, 0, len(addrs))
	suffix := "/p2p/" + s.host.ID().String()
	for _, a := range addrs {
		out = append(out, a.String()+suffix)
	}
	sort.Strings(out)
	return out
}

// Stats returns a live telemetry snapshot of reservations, circuits, and DHT size.
func (s *RelayServer) Stats() RelayServerStats {
	dhtSize := 0
	if s.kadDHT != nil {
		dhtSize = s.kadDHT.RoutingTable().Size()
	}
	return RelayServerStats{
		PeerID:               s.host.ID().String(),
		ListenAddrs:          s.FullAddrs(),
		ConnectedPeers:       len(s.host.Network().Peers()),
		DHTRoutingTableSize:  dhtSize,
		ActiveReservations:   s.metrics.activeReservations.Load(),
		TotalReservations:    s.metrics.totalReservations.Load(),
		RejectedReservations: s.metrics.rejectedReservations.Load(),
		ActiveCircuits:       s.metrics.activeCircuits.Load(),
		TotalCircuits:        s.metrics.totalCircuits.Load(),
		RejectedCircuits:     s.metrics.rejectedCircuits.Load(),
		BytesRelayedTotal:    s.metrics.bytesTransferred.Load(),
	}
}

// Close cleanly shuts down the Circuit Relay v2 service, Kademlia DHT, and libp2p host.
func (s *RelayServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	var errs []error
	if s.relay != nil {
		if err := s.relay.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close relay service: %w", err))
		}
	}
	if s.kadDHT != nil {
		if err := s.kadDHT.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close relay dht: %w", err))
		}
	}
	if s.host != nil {
		if err := s.host.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close relay host: %w", err))
		}
	}
	return errors.Join(errs...)
}
