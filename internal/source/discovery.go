package source

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

// Core M18.3 signed source-peer discovery.
//
// Scope implemented in this milestone:
//   - GLOBAL: an opt-in public GossipSub topic carrying signed, short-lived
//     advertisements of the source-peer ROLE only (peer/user id, public
//     addresses, capability flags). No provider, account, budget or policy data.
//   - GRANT: the same signed advertisement exchanged out-of-band; importing it
//     verifies the signature/expiry and adds a directly trusted peer.
//
// Group-scoped discovery (a topic derived from GroupSecret) is deliberately not
// implemented here: it needs per-group topic derivation and consent wiring that
// does not exist yet, and faking it on a public topic would leak group
// membership. See SPEC.md M18.3/M18.4.
const (
	discoveryTopicName = "/peerpolis/source-ad/1.0.0"
	discoveryDomain    = "peerpolis/source-ad/v1"
	discoveryVersion   = uint32(1)

	discoveryMaxAddresses    = 8
	discoveryMaxAddrLen      = 256
	discoveryMaxCapabilities = 8
	discoveryMaxCache        = 256
	discoveryMaxMessageBytes = 16 * 1024
	discoveryMaxTTL          = 15 * time.Minute
	discoveryGrantMaxTTL     = 30 * 24 * time.Hour
	discoveryGrantDefaultTTL = 7 * 24 * time.Hour
	discoveryMinInterval     = 15 * time.Second
	discoveryClockSkew       = 5 * time.Minute
)

// discoveryPublishInterval is a variable so hermetic tests can shorten it.
var discoveryPublishInterval = 2 * time.Minute

// DiscoveryConfig exposes the live discovery preferences.
type DiscoveryConfig struct {
	DiscoverGlobal  bool
	AdvertiseGlobal bool
}

type discoveryManager struct {
	svc *Service

	mu              sync.Mutex
	discoverGlobal  bool
	advertiseGlobal bool
	topic           *pubsub.Topic
	sub             *pubsub.Subscription
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	started         bool
	cache           map[string]*pbv1.DiscoveredSourcePeer
	lastSeen        map[string]time.Time
}

func newDiscoveryManager(svc *Service, cfg Config) *discoveryManager {
	return &discoveryManager{
		svc:             svc,
		discoverGlobal:  cfg.DiscoverGlobal,
		advertiseGlobal: cfg.AdvertiseGlobal,
		cache:           make(map[string]*pbv1.DiscoveredSourcePeer),
		lastSeen:        make(map[string]time.Time),
	}
}

// start joins the discovery topic only when the user opted in to at least one
// direction. Discovery is live: SetDiscoveryConfig can start/stop it.
func (d *discoveryManager) start(ctx context.Context) {
	d.mu.Lock()
	if d.started || (!d.discoverGlobal && !d.advertiseGlobal) {
		d.mu.Unlock()
		return
	}
	d.started = true
	runCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.mu.Unlock()
	d.ensureJoined(runCtx)
}

func (d *discoveryManager) ensureJoined(ctx context.Context) {
	d.mu.Lock()
	if d.topic != nil || d.cancel == nil {
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()
	topic, err := d.svc.deps.Host.PubSub().Join(discoveryTopicName)
	if err != nil {
		d.svc.logger.Warn("source discovery join failed", "err", err)
		return
	}
	sub, err := topic.Subscribe()
	if err != nil {
		_ = topic.Close()
		d.svc.logger.Warn("source discovery subscribe failed", "err", err)
		return
	}
	d.mu.Lock()
	d.topic = topic
	d.sub = sub
	d.wg.Add(2)
	d.mu.Unlock()
	go func() {
		defer d.wg.Done()
		d.readLoop(ctx)
	}()
	go func() {
		defer d.wg.Done()
		d.publishLoop(ctx)
	}()
}

func (d *discoveryManager) stop() {
	d.mu.Lock()
	cancel := d.cancel
	topic, sub := d.topic, d.sub
	d.cancel = nil
	d.topic = nil
	d.sub = nil
	d.started = false
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if sub != nil {
		sub.Cancel()
	}
	if topic != nil {
		_ = topic.Close()
	}
	d.wg.Wait()
}

func (d *discoveryManager) readLoop(ctx context.Context) {
	d.mu.Lock()
	sub := d.sub
	d.mu.Unlock()
	if sub == nil {
		return
	}
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			if ctx.Err() == nil {
				d.svc.logger.Debug("source discovery subscription ended", "err", err)
			}
			return
		}
		if msg == nil || msg.GetFrom() == d.svc.deps.Host.PeerID() {
			continue
		}
		d.handleMessage(msg.GetData(), msg.GetFrom(), d.svc.clock().UTC())
	}
}

func (d *discoveryManager) publishLoop(ctx context.Context) {
	d.publishOnce(ctx)
	ticker := time.NewTicker(discoveryPublishInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.publishOnce(ctx)
		}
	}
}

func (d *discoveryManager) publishOnce(ctx context.Context) {
	d.mu.Lock()
	enabled := d.advertiseGlobal
	topic := d.topic
	d.mu.Unlock()
	if !enabled || topic == nil || !d.svc.cfg.Enabled {
		return
	}
	adv, err := d.svc.buildAdvertisement(pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL, discoveryMaxTTL)
	if err != nil {
		d.svc.logger.Warn("source discovery sign failed", "err", err)
		return
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(adv)
	if err != nil {
		return
	}
	if err := topic.Publish(ctx, raw); err != nil && ctx.Err() == nil {
		d.svc.logger.Debug("source discovery publish failed", "err", err)
	}
}

func (d *discoveryManager) handleMessage(data []byte, from peer.ID, now time.Time) {
	if len(data) == 0 || len(data) > discoveryMaxMessageBytes {
		return
	}
	adv := &pbv1.DebridSourceAdvertisement{}
	if err := proto.Unmarshal(data, adv); err != nil {
		return
	}
	if adv.GetScope() != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL {
		return
	}
	validated, err := validateAdvertisement(adv, from, now, true, discoveryMaxTTL)
	if err != nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if last, ok := d.lastSeen[validated.PeerId]; ok && now.Sub(last) < discoveryMinInterval {
		return
	}
	d.lastSeen[validated.PeerId] = now
	d.cache[validated.PeerId] = validated
	d.evictLocked(now)
}

func (d *discoveryManager) evictLocked(now time.Time) {
	for id, p := range d.cache {
		if p.GetExpiresAtMs() <= now.UnixMilli() {
			delete(d.cache, id)
		}
	}
	for len(d.cache) > discoveryMaxCache {
		victim := ""
		var oldest int64
		for id, p := range d.cache {
			if victim == "" || p.GetIssuedAtMs() < oldest {
				victim, oldest = id, p.GetIssuedAtMs()
			}
		}
		delete(d.cache, victim)
	}
}

func (d *discoveryManager) list(includeGrants bool, now time.Time) []*pbv1.DiscoveredSourcePeer {
	d.mu.Lock()
	d.evictLocked(now)
	out := make([]*pbv1.DiscoveredSourcePeer, 0, len(d.cache))
	for _, p := range d.cache {
		if !includeGrants && p.GetScope() == pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT {
			continue
		}
		out = append(out, proto.Clone(p).(*pbv1.DiscoveredSourcePeer))
	}
	d.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].GetPeerId() != out[j].GetPeerId() {
			return out[i].GetPeerId() < out[j].GetPeerId()
		}
		return out[i].GetScope() < out[j].GetScope()
	})
	return out
}

func (d *discoveryManager) addGrant(adv *pbv1.DiscoveredSourcePeer) {
	d.mu.Lock()
	d.cache[adv.GetPeerId()] = adv
	d.evictLocked(time.Now().UTC())
	d.mu.Unlock()
}

// buildAdvertisement creates and signs one advertisement for this daemon.
func (s *Service) buildAdvertisement(scope pbv1.DebridSourceAdScope, ttl time.Duration) (*pbv1.DebridSourceAdvertisement, error) {
	if s == nil || s.deps.Identity == nil {
		return nil, errors.New("source discovery: identity is required")
	}
	now := s.clock().UTC()
	if ttl <= 0 {
		ttl = discoveryMaxTTL
	}
	cert := s.deps.Identity.DeviceCertificate()
	if cert == nil {
		return nil, errors.New("source discovery: device certificate missing")
	}
	signature := []byte(nil)
	adv := &pbv1.DebridSourceAdvertisement{
		Version:      discoveryVersion,
		PeerId:       s.deps.Host.PeerID().String(),
		UserId:       s.deps.Identity.UserID(),
		Addresses:    boundedAddrs(s.deps.Host.FullAddrs()),
		Capabilities: []string{"source_requests"},
		Scope:        scope,
		IssuedAtMs:   now.UnixMilli(),
		ExpiresAtMs:  now.Add(ttl).UnixMilli(),
		DeviceCert:   mustMarshalCert(s.deps.Identity),
		Signature:    signature,
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(adv)
	if err != nil {
		return nil, fmt.Errorf("source discovery: marshal advertisement: %w", err)
	}
	sig, err := s.deps.Identity.SignDomain(discoveryDomain, payload)
	if err != nil {
		return nil, fmt.Errorf("source discovery: sign advertisement: %w", err)
	}
	adv.Signature = sig
	return adv, nil
}

// validateAdvertisement verifies identity binding, certificate, signature, scope
// and TTL bounds for an advertisement. topicScope restricts which scope is
// accepted from the network.
func validateAdvertisement(adv *pbv1.DebridSourceAdvertisement, from peer.ID, now time.Time, topicScope bool, maxTTL time.Duration) (*pbv1.DiscoveredSourcePeer, error) {
	if adv == nil || adv.GetVersion() != discoveryVersion {
		return nil, errors.New("source discovery: unsupported advertisement")
	}
	if topicScope && adv.GetScope() != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL {
		return nil, errors.New("source discovery: invalid topic scope")
	}
	if len(adv.GetSignature()) == 0 || len(adv.GetDeviceCert()) == 0 {
		return nil, errors.New("source discovery: unsigned advertisement")
	}
	peerIDText := strings.TrimSpace(adv.GetPeerId())
	parsedFrom, err := peer.Decode(peerIDText)
	if err != nil || parsedFrom != from {
		return nil, errors.New("source discovery: peer id mismatch")
	}
	cert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(adv.GetDeviceCert(), cert); err != nil {
		return nil, errors.New("source discovery: invalid certificate")
	}
	if err := control.VerifyDeviceCertMatchesPeer(cert, from, now); err != nil {
		return nil, fmt.Errorf("source discovery: %w", err)
	}
	expectedUser, err := ppcrypto.DeriveUserID(cert.GetUserPubKey())
	if err != nil || expectedUser != adv.GetUserId() {
		return nil, errors.New("source discovery: user id mismatch")
	}
	issued := time.UnixMilli(adv.GetIssuedAtMs())
	expires := time.UnixMilli(adv.GetExpiresAtMs())
	if adv.GetIssuedAtMs() <= 0 || adv.GetExpiresAtMs() <= 0 {
		return nil, errors.New("source discovery: invalid timestamps")
	}
	if issued.Before(now.Add(-discoveryClockSkew)) || issued.After(now.Add(discoveryClockSkew)) {
		return nil, errors.New("source discovery: stale advertisement")
	}
	if !expires.After(now) || expires.Sub(issued) > maxTTL {
		return nil, errors.New("source discovery: expired advertisement")
	}
	if len(adv.GetAddresses()) > discoveryMaxAddresses || len(adv.GetCapabilities()) > discoveryMaxCapabilities {
		return nil, errors.New("source discovery: too many fields")
	}
	for _, addr := range adv.GetAddresses() {
		if len(addr) == 0 || len(addr) > discoveryMaxAddrLen {
			return nil, errors.New("source discovery: invalid address")
		}
	}
	payloadAdv := proto.Clone(adv).(*pbv1.DebridSourceAdvertisement)
	payloadAdv.Signature = nil
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(payloadAdv)
	if err != nil {
		return nil, errors.New("source discovery: marshal payload")
	}
	if err := ppcrypto.VerifyDomainSignature(cert, discoveryDomain, payload, adv.GetSignature()); err != nil {
		return nil, err
	}
	return &pbv1.DiscoveredSourcePeer{
		PeerId:       peerIDText,
		UserId:       adv.GetUserId(),
		Addresses:    append([]string(nil), adv.GetAddresses()...),
		Capabilities: append([]string(nil), adv.GetCapabilities()...),
		Scope:        adv.GetScope(),
		IssuedAtMs:   adv.GetIssuedAtMs(),
		ExpiresAtMs:  adv.GetExpiresAtMs(),
		Verified:     true,
	}, nil
}

func boundedAddrs(addrs []string) []string {
	out := make([]string, 0, min(len(addrs), discoveryMaxAddresses))
	for _, addr := range addrs {
		addr = strings.TrimSpace(addr)
		if addr == "" || len(addr) > discoveryMaxAddrLen {
			continue
		}
		out = append(out, addr)
		if len(out) >= discoveryMaxAddresses {
			break
		}
	}
	return out
}

// DiscoveryConfig returns the live discovery preferences and consent warnings.
func (s *Service) DiscoveryConfig() DiscoveryConfig {
	if s == nil || s.discovery == nil {
		return DiscoveryConfig{}
	}
	s.discovery.mu.Lock()
	defer s.discovery.mu.Unlock()
	return DiscoveryConfig{DiscoverGlobal: s.discovery.discoverGlobal, AdvertiseGlobal: s.discovery.advertiseGlobal}
}

// SetDiscoveryConfig applies discovery preferences live and starts/stops the
// topic as needed. Persistence is the caller's responsibility.
func (s *Service) SetDiscoveryConfig(discoverGlobal, advertiseGlobal bool) DiscoveryConfig {
	if s == nil || s.discovery == nil {
		return DiscoveryConfig{}
	}
	d := s.discovery
	d.mu.Lock()
	d.discoverGlobal = discoverGlobal
	d.advertiseGlobal = advertiseGlobal
	needStart := !d.started && (discoverGlobal || advertiseGlobal)
	d.mu.Unlock()
	if needStart {
		// Reuse the service context created at Start.
		d.start(s.ctx)
		return s.DiscoveryConfig()
	}
	if !discoverGlobal && !advertiseGlobal {
		d.stop()
	}
	return s.DiscoveryConfig()
}

// ListDiscoveredSourcePeers returns verified, unexpired advertisements.
func (s *Service) ListDiscoveredSourcePeers(includeGrants bool) []*pbv1.DiscoveredSourcePeer {
	if s == nil || s.discovery == nil {
		return nil
	}
	return s.discovery.list(includeGrants, s.clock().UTC())
}

// CreateSourcePeerGrant signs a direct (out-of-band) advertisement for this peer.
func (s *Service) CreateSourcePeerGrant(ttl time.Duration) (string, int64, error) {
	if s == nil || s.discovery == nil {
		return "", 0, errors.New("source discovery unavailable")
	}
	if ttl <= 0 {
		ttl = discoveryGrantDefaultTTL
	}
	if ttl > discoveryGrantMaxTTL {
		ttl = discoveryGrantMaxTTL
	}
	adv, err := s.buildAdvertisement(pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT, ttl)
	if err != nil {
		return "", 0, err
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(adv)
	if err != nil {
		return "", 0, err
	}
	return base64.RawURLEncoding.EncodeToString(raw), adv.GetExpiresAtMs(), nil
}

// ImportSourcePeerGrant verifies an out-of-band grant and caches it as a
// directly trusted discovered peer.
func (s *Service) ImportSourcePeerGrant(grant string) (*pbv1.DiscoveredSourcePeer, error) {
	if s == nil || s.discovery == nil {
		return nil, errors.New("source discovery unavailable")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(grant))
	if err != nil || len(raw) == 0 || len(raw) > discoveryMaxMessageBytes {
		return nil, errors.New("invalid source peer grant")
	}
	adv := &pbv1.DebridSourceAdvertisement{}
	if err := proto.Unmarshal(raw, adv); err != nil {
		return nil, errors.New("invalid source peer grant")
	}
	if adv.GetScope() != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT {
		return nil, errors.New("invalid source peer grant")
	}
	from, err := peer.Decode(strings.TrimSpace(adv.GetPeerId()))
	if err != nil {
		return nil, errors.New("invalid source peer grant")
	}
	validated, err := validateAdvertisement(adv, from, s.clock().UTC(), false, discoveryGrantMaxTTL)
	if err != nil {
		return nil, fmt.Errorf("verify source peer grant: %w", err)
	}
	s.discovery.addGrant(validated)
	return validated, nil
}
