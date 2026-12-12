package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/connmgr"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	libp2pmetrics "github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	"github.com/libp2p/go-libp2p/p2p/discovery/routing"
	"github.com/libp2p/go-libp2p/p2p/muxer/yamux"
	"github.com/libp2p/go-libp2p/p2p/security/noise"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/tcp"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// SyncProtocolID is the canonical libp2p stream protocol for Merkle-DAG GroupEvent sync.
	SyncProtocolID protocol.ID = "/peerpolis/sync/1.0.0"
	// MDNSServiceTag identifies PeerPolis nodes on the local network (LAN / Tier 0).
	MDNSServiceTag = "peerpolis-mdns"
	// DHTProtocolPrefix namespaces PeerPolis Kademlia DHT traffic.
	DHTProtocolPrefix protocol.ID = "/peerpolis"
)

// HostConfig configures the Control Plane go-libp2p host.
type HostConfig struct {
	ListenAddrs []string
	// IPPreference shapes listen/announce/dial families: auto, ipv4 or ipv6.
	// Empty behaves like auto.
	IPPreference      string
	EnableMDNS        bool
	EnableDHT         bool
	DHTMode           dht.ModeOpt
	EnableNAT         bool
	RelayAddrs        []string
	ForceReachability ppnet.ReachabilityMode
	BootstrapPeers    []string
	BandwidthGovernor *ppnet.BandwidthGovernor
	ConnectionGater   connmgr.ConnectionGater
	// Core M33 egress controls. A nil or disabled Proxy keeps the exact pre-M33
	// transport set (QUIC + TCP); an enabled proxy forces TCP-only, proxy-dialed
	// transports so the control plane can never dial around the tunnel.
	Proxy    *ppnet.Proxy
	IPFilter *ppnet.Filter
	Counters *ppnet.Counters
	Logger   *slog.Logger
}

// Host encapsulates the single go-libp2p host, Kademlia DHT, mDNS, NAT/Relay manager, and GossipSub instance per daemon.
type Host struct {
	identity          *ppcrypto.Identity
	ipPreference      string
	ipFallback        bool
	raw               host.Host
	kadDHT            *dht.IpfsDHT
	routingDisc       *routing.RoutingDiscovery
	pubsub            *pubsub.PubSub
	mdnsSvc           mdns.Service
	natMgr            *ppnet.NATRelayManager
	portMapping       ppnet.PortMappingProvider
	forceReachability ppnet.ReachabilityMode
	bwCounter         *libp2pmetrics.BandwidthCounter
	logger            *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	dhtLookupCount      atomic.Uint64
	dhtLookupTotalNanos atomic.Uint64

	mu              sync.RWMutex
	onPeerConnected func(peer.ID)
	// peerUserIDResolver is the optional bulk authenticated-user resolver consulted by
	// ConnectionSnapshots. It is guarded by mu so registration is safe while diagnostics
	// read snapshots, and it is invoked outside mu.
	peerUserIDResolver func([]string) map[string]string
	closed             bool

	// peerSourcesMu guards the bounded discovery-source registry. It is deliberately
	// separate from mu so mDNS/DHT/PrivatePEX hooks never contend with connection
	// callbacks or diagnostics resolver access.
	peerSourcesMu sync.Mutex
	peerSources   map[peer.ID]peerSourceRecord
}

// NewHost initializes a pure-Go (CGO_ENABLED=0) libp2p host with QUIC + TCP/Noise transports,
// optional NAT traversal, mDNS LAN discovery, Kademlia DHT, and GossipSub.
func NewHost(ctx context.Context, id *ppcrypto.Identity, cfg HostConfig) (*Host, error) {
	if id == nil {
		return nil, errors.New("new host: nil identity")
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	privKey, err := libp2pcrypto.UnmarshalEd25519PrivateKey(id.NodePrivateKey())
	if err != nil {
		return nil, fmt.Errorf("new host: convert ed25519 node key: %w", err)
	}

	proxyActive := cfg.Proxy != nil && cfg.Proxy.Enabled()

	preference := normalizeIPPreference(cfg.IPPreference)
	listenAddrs := cfg.ListenAddrs
	if len(listenAddrs) == 0 {
		listenAddrs = defaultListenAddrsForPreference(preference)
	}
	listenAddrs, fallback := filterListenAddrsByPreference(listenAddrs, preference)
	if proxyActive {
		listenAddrs = ppnet.ProxyCompatibleListenAddrs(listenAddrs)
	}

	bwCounter := libp2pmetrics.NewBandwidthCounter()

	opts := []libp2p.Option{
		libp2p.Identity(privKey),
		libp2p.ListenAddrStrings(listenAddrs...),
		libp2p.Security(noise.ID, noise.New),
		libp2p.Muxer(yamux.ID, yamux.DefaultTransport),
		libp2p.BandwidthReporter(bwCounter),
	}
	if preference == config.IPPreferenceIPv4 || preference == config.IPPreferenceIPv6 {
		opts = append(opts,
			libp2p.AddrsFactory(func(addrs []ma.Multiaddr) []ma.Multiaddr {
				return preferMultiaddrsByFamily(addrs, preference)
			}),
			libp2p.DialRanker(network.DialRanker(func(addrs []ma.Multiaddr) []network.AddrDelay {
				want := "ipv4"
				if preference == "ipv6" {
					want = "ipv6"
				}
				out := make([]network.AddrDelay, 0, len(addrs))
				for _, a := range addrs {
					delay := 250 * time.Millisecond
					if multiaddrFamily(a) == want {
						delay = 0
					}
					out = append(out, network.AddrDelay{Addr: a, Delay: delay})
				}
				return out
			})),
		)
	}
	switch {
	case proxyActive && cfg.BandwidthGovernor != nil:
		// QUIC is a UDP transport and cannot traverse the tunnel, so it is not
		// registered at all; the TCP transport uses the proxy as its only dialer.
		proxiedTCP, perr := cfg.BandwidthGovernor.WrapProxiedTCPTransport(cfg.Proxy)
		if perr != nil {
			return nil, fmt.Errorf("new host: proxied tcp transport: %w", perr)
		}
		opts = append(opts, libp2p.Transport(proxiedTCP))
	case proxyActive:
		proxiedTCP, perr := ppnet.ProxiedTCPTransport(cfg.Proxy)
		if perr != nil {
			return nil, fmt.Errorf("new host: proxied tcp transport: %w", perr)
		}
		opts = append(opts, libp2p.Transport(proxiedTCP))
	case cfg.BandwidthGovernor != nil:
		opts = append(opts,
			libp2p.Transport(cfg.BandwidthGovernor.WrapQUICTransport),
			libp2p.Transport(cfg.BandwidthGovernor.WrapTCPTransport),
		)
	default:
		opts = append(opts,
			libp2p.Transport(libp2pquic.NewTransport),
			libp2p.Transport(tcp.NewTCPTransport),
		)
	}
	gater := cfg.ConnectionGater
	if cfg.Proxy != nil || cfg.IPFilter != nil || cfg.Counters != nil {
		gater = ppnet.NewGuardedGater(gater, cfg.IPFilter, cfg.Proxy, cfg.Counters, logger)
	}
	if gater != nil {
		opts = append(opts, libp2p.ConnectionGater(gater))
	}

	natCfg := ppnet.NATConfig{
		EnableNAT:         cfg.EnableNAT,
		RelayAddrs:        cfg.RelayAddrs,
		ForceReachability: cfg.ForceReachability,
		Logger:            logger,
	}
	natOpts, hpTracker, staticRelays := ppnet.BuildLibp2pNATOptions(natCfg)
	if len(natOpts) > 0 {
		opts = append(opts, natOpts...)
	}

	rawHost, err := libp2p.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("new host: create libp2p host: %w", err)
	}

	var natMgr *ppnet.NATRelayManager
	if cfg.EnableNAT || len(staticRelays) > 0 || cfg.ForceReachability != ppnet.ReachabilityAuto {
		natMgr, err = ppnet.NewNATRelayManager(rawHost, hpTracker, staticRelays, natCfg)
		if err != nil {
			_ = rawHost.Close()
			return nil, fmt.Errorf("new host: init nat relay manager: %w", err)
		}
	}

	hostCtx, cancel := context.WithCancel(context.Background())

	ps, err := pubsub.NewGossipSub(hostCtx, rawHost, pubsub.WithFloodPublish(true))
	if err != nil {
		cancel()
		if natMgr != nil {
			_ = natMgr.Close()
		}
		_ = rawHost.Close()
		return nil, fmt.Errorf("new host: init gossipsub: %w", err)
	}

	h := &Host{
		identity:          id,
		ipPreference:      preference,
		ipFallback:        fallback,
		raw:               rawHost,
		pubsub:            ps,
		natMgr:            natMgr,
		forceReachability: cfg.ForceReachability,
		bwCounter:         bwCounter,
		logger:            logger,
		ctx:               hostCtx,
		cancel:            cancel,
		peerSources:       make(map[peer.ID]peerSourceRecord),
	}

	rawHost.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, conn network.Conn) {
			remote := conn.RemotePeer()
			if remote == rawHost.ID() {
				return
			}
			h.mu.RLock()
			cb := h.onPeerConnected
			closed := h.closed
			h.mu.RUnlock()
			if cb != nil && !closed {
				go cb(remote)
			}
		},
	})

	if cfg.EnableDHT {
		mode := cfg.DHTMode
		if mode == 0 {
			mode = dht.ModeAuto
		}
		var bootstrapInfos []peer.AddrInfo
		for _, addrStr := range cfg.BootstrapPeers {
			ai, perr := ParsePeerAddrInfo(addrStr)
			if perr != nil {
				logger.Warn("ignoring invalid DHT bootstrap multiaddr", "addr", addrStr, "err", perr)
				continue
			}
			bootstrapInfos = append(bootstrapInfos, *ai)
		}

		dhtOpts := []dht.Option{
			dht.ProtocolPrefix(DHTProtocolPrefix),
			dht.Mode(mode),
		}
		if len(bootstrapInfos) > 0 {
			dhtOpts = append(dhtOpts, dht.BootstrapPeers(bootstrapInfos...))
		}

		kad, err := dht.New(rawHost, dhtOpts...)
		if err != nil {
			cancel()
			_ = rawHost.Close()
			return nil, fmt.Errorf("new host: init kademlia dht: %w", err)
		}
		if err := kad.Bootstrap(ctx); err != nil {
			logger.Warn("kademlia dht bootstrap returned error", "err", err)
		}
		h.kadDHT = kad
		h.routingDisc = routing.NewRoutingDiscovery(kad)
	}

	if cfg.EnableMDNS {
		svc := mdns.NewMdnsService(rawHost, MDNSServiceTag, &mdnsNotifee{host: h})
		if err := svc.Start(); err != nil {
			logger.Warn("failed to start mDNS discovery; continuing without LAN mDNS", "err", err)
		} else {
			h.mdnsSvc = svc
		}
	}

	return h, nil
}

type mdnsNotifee struct {
	host *Host
}

func (n *mdnsNotifee) HandlePeerFound(pi peer.AddrInfo) {
	if pi.ID == n.host.raw.ID() {
		return
	}
	n.host.recordPeerSource(pi.ID, "mdns")
	go func() {
		dialCtx, cancel := context.WithTimeout(n.host.ctx, 5*time.Second)
		defer cancel()
		if err := n.host.raw.Connect(dialCtx, pi); err != nil {
			n.host.logger.Debug("mdns peer connect failed", "peer_id", pi.ID.String(), "err", err)
		}
	}()
}

// Raw returns the underlying libp2p host.Host.
func (h *Host) Raw() host.Host {
	return h.raw
}

// PubSub returns the host's GossipSub router.
func (h *Host) PubSub() *pubsub.PubSub {
	return h.pubsub
}

// Identity returns the local cryptographic Identity backing this host.
func (h *Host) Identity() *ppcrypto.Identity {
	return h.identity
}

// PeerID returns the libp2p PeerID derived from NodeKey.
func (h *Host) PeerID() peer.ID {
	return h.raw.ID()
}

// FullAddrs returns all listen multiaddrs suffixed with /p2p/<PeerID>, followed by any
// active Circuit Relay v2 /p2p-circuit multiaddrs so invites and identity responses advertise
// relay reachability for symmetric-NAT peers.
func (h *Host) FullAddrs() []string {
	addrs := h.raw.Addrs()
	p2pSuffix := "/p2p/" + h.raw.ID().String()
	out := make([]string, 0, len(addrs)+2)
	seen := make(map[string]struct{}, len(addrs)+2)
	for _, a := range addrs {
		full := a.String() + p2pSuffix
		if _, dup := seen[full]; dup {
			continue
		}
		seen[full] = struct{}{}
		out = append(out, full)
	}
	if h.natMgr != nil {
		for _, relayAddr := range h.natMgr.Snapshot().ActiveRelayAddrs {
			trimmed := strings.TrimSpace(relayAddr)
			if trimmed == "" || !strings.Contains(trimmed, "/p2p-circuit") {
				continue
			}
			if _, dup := seen[trimmed]; dup {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

// SetOnPeerConnected registers a callback invoked asynchronously whenever a remote peer connects.
func (h *Host) SetOnPeerConnected(fn func(peer.ID)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.onPeerConnected = fn
}

// ConnectMultiaddr parses a full /p2p/<PeerID> multiaddr and dials the peer.
func (h *Host) ConnectMultiaddr(ctx context.Context, addrStr string) (peer.ID, error) {
	ai, err := ParsePeerAddrInfo(addrStr)
	if err != nil {
		return "", err
	}
	if ai.ID == h.raw.ID() {
		return ai.ID, nil
	}
	if err := h.raw.Connect(ctx, *ai); err != nil {
		return "", fmt.Errorf("connect peer %s: %w", ai.ID.String(), err)
	}
	h.recordPeerSource(ai.ID, "manual")
	return ai.ID, nil
}

// AdvertiseRendezvous announces this node on the Kademlia DHT under the rotating RendezvousKey hex string.
func (h *Host) AdvertiseRendezvous(ctx context.Context, rendezvousHex string) error {
	if h.routingDisc == nil {
		return nil
	}
	started := time.Now()
	_, err := h.routingDisc.Advertise(ctx, rendezvousHex)
	h.recordDHTLookup(time.Since(started))
	if err != nil {
		return fmt.Errorf("dht advertise %s: %w", rendezvousHex, err)
	}
	return nil
}

// FindRendezvousPeers queries the Kademlia DHT for peers advertising rendezvousHex.
func (h *Host) FindRendezvousPeers(ctx context.Context, rendezvousHex string) ([]peer.AddrInfo, error) {
	if h.routingDisc == nil {
		return nil, nil
	}
	started := time.Now()
	ch, err := h.routingDisc.FindPeers(ctx, rendezvousHex)
	if err != nil {
		h.recordDHTLookup(time.Since(started))
		return nil, fmt.Errorf("dht find peers %s: %w", rendezvousHex, err)
	}
	var out []peer.AddrInfo
	for pi := range ch {
		if pi.ID == "" || pi.ID == h.raw.ID() {
			continue
		}
		out = append(out, pi)
	}
	h.recordDHTLookup(time.Since(started))
	return out, nil
}

func (h *Host) recordDHTLookup(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.dhtLookupCount.Add(1)
	h.dhtLookupTotalNanos.Add(uint64(d.Nanoseconds()))
}

// DHTRoutingTableSize returns the number of peers currently in the Kademlia DHT routing table.
func (h *Host) DHTRoutingTableSize() int {
	if h == nil || h.kadDHT == nil {
		return 0
	}
	return h.kadDHT.RoutingTable().Size()
}

// DHTAvgLookupMS returns the rolling mean Kademlia DHT lookup latency in milliseconds.
func (h *Host) DHTAvgLookupMS() float64 {
	if h == nil {
		return 0
	}
	count := h.dhtLookupCount.Load()
	if count == 0 {
		return 0
	}
	totalNanos := h.dhtLookupTotalNanos.Load()
	return float64(totalNanos) / float64(count) / float64(time.Millisecond)
}

// AttachPortMapping wires the Milestone 16 port-mapping supervisor into host telemetry.
func (h *Host) AttachPortMapping(provider ppnet.PortMappingProvider) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.portMapping = provider
	h.mu.Unlock()
}

// NATTelemetry returns live NAT reachability, active relay circuit multiaddrs,
// DCUtR upgrade counts, and Milestone 16 port-mapping/reachability diagnostics.
func (h *Host) NATTelemetry() ppnet.NATTelemetry {
	if h == nil {
		return ppnet.NATTelemetry{Reachability: pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN}
	}
	telemetry := ppnet.NATTelemetry{Reachability: pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN}
	if h.natMgr != nil {
		telemetry = h.natMgr.Snapshot()
	}
	h.mu.RLock()
	provider := h.portMapping
	force := h.forceReachability
	h.mu.RUnlock()
	if provider != nil {
		telemetry.PortMapping = provider.PortMappingSnapshot()
	}
	verdict, reachable, forced := ppnet.DeriveReachability(
		telemetry.Reachability, force, len(telemetry.ActiveRelayAddrs), telemetry.PortMapping,
	)
	telemetry.InternetReachability = verdict
	telemetry.InternetReachable = reachable
	telemetry.ReachabilityForced = forced
	return telemetry
}

// NATRelayManager returns the underlying NATRelayManager, if enabled.
func (h *Host) NATRelayManager() *ppnet.NATRelayManager {
	if h == nil {
		return nil
	}
	return h.natMgr
}

// BandwidthStats returns cumulative and rolling libp2p transport byte counters.
func (h *Host) BandwidthStats() libp2pmetrics.Stats {
	if h == nil || h.bwCounter == nil {
		return libp2pmetrics.Stats{}
	}
	return h.bwCounter.GetBandwidthTotals()
}

// Close shuts down mDNS, NAT/Relay tracking, DHT, and the libp2p host cleanly.
func (h *Host) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.onPeerConnected = nil
	h.mu.Unlock()

	h.cancel()

	var errs []error
	if h.mdnsSvc != nil {
		if err := h.mdnsSvc.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close mdns: %w", err))
		}
	}
	if h.natMgr != nil {
		if err := h.natMgr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close nat relay manager: %w", err))
		}
	}
	if h.kadDHT != nil {
		if err := h.kadDHT.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close dht: %w", err))
		}
	}
	if err := h.raw.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close libp2p host: %w", err))
	}
	return errors.Join(errs...)
}

// ParsePeerAddrInfo parses a multiaddr string containing a /p2p/<PeerID> component.
func ParsePeerAddrInfo(addrStr string) (*peer.AddrInfo, error) {
	maddr, err := ma.NewMultiaddr(addrStr)
	if err != nil {
		return nil, fmt.Errorf("parse multiaddr %q: %w", addrStr, err)
	}
	ai, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return nil, fmt.Errorf("extract peer info from %q: %w", addrStr, err)
	}
	return ai, nil
}

// VerifyDeviceCertMatchesPeer verifies that cert is valid at now and that its NodePubKey
// corresponds cryptographically to remotePeer.
func VerifyDeviceCertMatchesPeer(cert *pbv1.DeviceCertificate, remotePeer peer.ID, now time.Time) error {
	if err := ppcrypto.VerifyDeviceCertificate(cert, now); err != nil {
		return fmt.Errorf("verify peer cert: %w", err)
	}
	pub, err := libp2pcrypto.UnmarshalEd25519PublicKey(cert.NodePubKey)
	if err != nil {
		return fmt.Errorf("verify peer cert: unmarshal node_pub_key: %w", err)
	}
	derivedID, err := peer.IDFromPublicKey(pub)
	if err != nil {
		return fmt.Errorf("verify peer cert: derive peer id: %w", err)
	}
	if derivedID != remotePeer {
		return fmt.Errorf("verify peer cert: node_pub_key peer id %s does not match remote peer %s", derivedID, remotePeer)
	}
	return nil
}

// Core M39: address-family preference helpers. They are pure so the listen,
// announce and dial behaviour can be tested without a live host.

func normalizeIPPreference(pref string) string {
	switch strings.ToLower(strings.TrimSpace(pref)) {
	case "ipv4":
		return "ipv4"
	case "ipv6":
		return "ipv6"
	default:
		return "auto"
	}
}

func defaultListenAddrsForPreference(pref string) []string {
	if pref == "ipv6" {
		if hasGlobalIPv6() {
			return []string{"/ip6/::/udp/0/quic-v1", "/ip6/::/tcp/0"}
		}
		// No usable IPv6: keep the host reachable over IPv4 and report fallback.
		return []string{"/ip4/0.0.0.0/udp/0/quic-v1", "/ip4/0.0.0.0/tcp/0"}
	}
	return []string{"/ip4/0.0.0.0/udp/0/quic-v1", "/ip4/0.0.0.0/tcp/0"}
}

func filterListenAddrsByPreference(addrs []string, pref string) ([]string, bool) {
	if pref != "ipv4" && pref != "ipv6" {
		return addrs, false
	}
	want := "ip4"
	if pref == "ipv6" {
		want = "ip6"
	}
	out := make([]string, 0, len(addrs))
	for _, raw := range addrs {
		if strings.Contains(raw, "/"+want+"/") {
			out = append(out, raw)
		}
	}
	if len(out) == 0 {
		return addrs, true
	}
	return out, false
}

func multiaddrFamily(a ma.Multiaddr) string {
	for _, p := range a.Protocols() {
		switch p.Code {
		case ma.P_IP4:
			return "ipv4"
		case ma.P_IP6:
			return "ipv6"
		}
	}
	return ""
}

func preferMultiaddrsByFamily(addrs []ma.Multiaddr, pref string) []ma.Multiaddr {
	if pref != "ipv4" && pref != "ipv6" || len(addrs) < 2 {
		return addrs
	}
	want := "ipv4"
	if pref == "ipv6" {
		want = "ipv6"
	}
	first := make([]ma.Multiaddr, 0, len(addrs))
	rest := make([]ma.Multiaddr, 0, len(addrs))
	for _, a := range addrs {
		if multiaddrFamily(a) == want {
			first = append(first, a)
		} else {
			rest = append(rest, a)
		}
	}
	return append(first, rest...)
}

func hasGlobalIPv6() bool {
	ifaces, err := net.Interfaces()
	if err != nil {
		return false
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipnet, ok := a.(*net.IPNet)
			if !ok || ipnet.IP.To4() != nil || ipnet.IP.IsLoopback() || ipnet.IP.IsLinkLocalUnicast() {
				continue
			}
			return true
		}
	}
	return false
}

// IPPreference returns the effective family preference ("auto", "ipv4", "ipv6").
func (h *Host) IPPreference() string {
	if h == nil {
		return "auto"
	}
	return h.ipPreference
}

// IPFallback reports that the preferred family was requested but no listen
// address of that family existed.
func (h *Host) IPFallback() bool {
	if h == nil {
		return false
	}
	return h.ipFallback
}

// ListenFamilies reports the distinct address families the host listens on.
func (h *Host) ListenFamilies() []string {
	if h == nil || h.raw == nil {
		return nil
	}
	return MultiaddrFamilies(h.raw.Network().ListenAddresses())
}

// AnnounceFamilies reports the distinct address families announced to peers.
func (h *Host) AnnounceFamilies() []string {
	if h == nil || h.raw == nil {
		return nil
	}
	return MultiaddrFamilies(h.raw.Addrs())
}

// MultiaddrFamilies returns the sorted distinct families of addrs.
func MultiaddrFamilies(addrs []ma.Multiaddr) []string {
	seen := make(map[string]struct{}, 2)
	out := make([]string, 0, 2)
	for _, a := range addrs {
		fam := multiaddrFamily(a)
		if fam == "" {
			continue
		}
		if _, ok := seen[fam]; ok {
			continue
		}
		seen[fam] = struct{}{}
		out = append(out, fam)
	}
	sort.Strings(out)
	return out
}
