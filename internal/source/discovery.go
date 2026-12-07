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

// Core M18.3/M18.4 signed source-peer discovery.
//
// Scopes:
//   - GLOBAL: opt-in public GossipSub topic with signed, short-lived
//     advertisements (role only: peer/user id, addresses, capability flags).
//   - GROUP: topic name derived from the group's GroupSecret, so only group
//     members can derive, publish or subscribe; advertisements are restricted to
//     that group.
//   - GRANT: the same signed advertisement exchanged out-of-band and imported.
//
// Advertisements never carry provider, account, budget, tracker or link data,
// and discovery never requests content by itself.
const (
	discoveryTopicName = "/peerpolis/source-ad/1.0.0"
	discoveryDomain    = "peerpolis/source-ad/v1"
	discoveryVersion   = uint32(1)

	discoveryMaxAddresses    = 8
	discoveryMaxAddrLen      = 256
	discoveryMaxCapabilities = 8
	discoveryMaxCache        = 256
	discoveryMaxGroups       = 32
	discoveryMaxMessageBytes = 16 * 1024
	discoveryMaxTTL          = 15 * time.Minute
	discoveryGrantMaxTTL     = 30 * 24 * time.Hour
	discoveryGrantDefaultTTL = 7 * 24 * time.Hour
	discoveryMinInterval     = 15 * time.Second
	discoveryClockSkew       = 5 * time.Minute
)

// discoveryPublishInterval is a variable so hermetic tests can shorten it.
var discoveryPublishInterval = 2 * time.Minute

// GroupTopicProvider derives the secret-scoped discovery topic for a group. It
// is implemented by internal/control.GroupManager; nil disables group scope.
type GroupTopicProvider interface {
	SourceDiscoveryTopic(ctx context.Context, groupID string) (string, bool)
}

// GroupDiscoveryStatusProvider optionally reports local group eligibility
// without deriving the topic (Core M18.4.2).
type GroupDiscoveryStatusProvider interface {
	SourceDiscoveryGroupStatus(ctx context.Context, groupID string) (joined, hasSecret, exists bool)
}

// GroupDiscoveryChannel is the per-group runtime state exposed to clients.
type GroupDiscoveryChannel struct {
	GroupID      string
	TopicDerived bool
	TopicJoined  bool
	Advertising  bool
	LastPublish  time.Time
	State        string
	Reason       string
}

// DiscoveryConfig exposes the live discovery preferences.
type DiscoveryConfig struct {
	DiscoverGlobal  bool
	AdvertiseGlobal bool
	DiscoveryGroups []string
	AdvertiseGroups []string
}

type discoveryChannel struct {
	key       string
	topicName string
	scope     pbv1.DebridSourceAdScope
	groupID   string
	advertise bool
	topic     *pubsub.Topic
	sub       *pubsub.Subscription
}

type discoveryManager struct {
	svc *Service

	mu              sync.Mutex
	discoverGlobal  bool
	advertiseGlobal bool
	discoveryGroups []string
	advertiseGroups []string
	channels        map[string]*discoveryChannel
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	started         bool
	publisherOn     bool
	cache           map[string]*pbv1.DiscoveredSourcePeer
	lastSeen        map[string]time.Time
	lastPublish     map[string]time.Time
}

func newDiscoveryManager(svc *Service, cfg Config) *discoveryManager {
	return &discoveryManager{
		svc:             svc,
		discoverGlobal:  cfg.DiscoverGlobal,
		advertiseGlobal: cfg.AdvertiseGlobal,
		discoveryGroups: normalizeGroupIDs(cfg.DiscoveryGroups),
		advertiseGroups: normalizeGroupIDs(cfg.AdvertiseGroups),
		channels:        make(map[string]*discoveryChannel),
		cache:           make(map[string]*pbv1.DiscoveredSourcePeer),
		lastSeen:        make(map[string]time.Time),
		lastPublish:     make(map[string]time.Time),
	}
}

func normalizeGroupIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if len(out) >= discoveryMaxGroups {
			break
		}
	}
	return out
}

func (d *discoveryManager) start(ctx context.Context) {
	d.mu.Lock()
	anyScope := d.discoverGlobal || d.advertiseGlobal || len(d.discoveryGroups) > 0 || len(d.advertiseGroups) > 0
	if d.started || !anyScope {
		d.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.started = true
	d.mu.Unlock()
	if !d.publisherOn {
		d.mu.Lock()
		d.publisherOn = true
		d.wg.Add(1)
		d.mu.Unlock()
		go func() {
			defer d.wg.Done()
			d.publishLoop(runCtx)
		}()
	}
	d.syncChannels(runCtx)
}

func (d *discoveryManager) stop() {
	d.mu.Lock()
	cancel := d.cancel
	channels := d.channels
	d.cancel = nil
	d.channels = make(map[string]*discoveryChannel)
	d.started = false
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, ch := range channels {
		d.closeChannel(ch)
	}
	d.wg.Wait()
	d.mu.Lock()
	d.publisherOn = false
	d.mu.Unlock()
}

func (d *discoveryManager) closeChannel(ch *discoveryChannel) {
	if ch == nil {
		return
	}
	if ch.sub != nil {
		ch.sub.Cancel()
	}
	if ch.topic != nil {
		_ = ch.topic.Close()
	}
}

// syncChannels joins/leaves topics to match the current preferences. Group
// topics are only joined when the daemon can derive them (member with secret).
func (d *discoveryManager) syncChannels(ctx context.Context) {
	desired := make(map[string]*discoveryChannel)
	if d.discoverGlobal || d.advertiseGlobal {
		desired["global"] = &discoveryChannel{
			key:       "global",
			topicName: discoveryTopicName,
			scope:     pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL,
			advertise: d.advertiseGlobal,
		}
	}
	if d.svc.deps.Groups != nil {
		seen := make(map[string]struct{})
		for _, list := range [][]string{d.discoveryGroups, d.advertiseGroups} {
			for _, groupID := range list {
				if _, ok := seen[groupID]; ok {
					continue
				}
				seen[groupID] = struct{}{}
				topicName, ok := d.svc.deps.Groups.SourceDiscoveryTopic(ctx, groupID)
				if !ok {
					continue
				}
				desired["group:"+groupID] = &discoveryChannel{
					key:       "group:" + groupID,
					topicName: topicName,
					scope:     pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP,
					groupID:   groupID,
					advertise: containsGroup(d.advertiseGroups, groupID),
				}
			}
		}
	}
	d.mu.Lock()
	for key, ch := range d.channels {
		if _, ok := desired[key]; ok {
			continue
		}
		delete(d.channels, key)
		go d.closeChannel(ch)
	}
	var toJoin []*discoveryChannel
	for key, ch := range desired {
		existing := d.channels[key]
		if existing != nil {
			existing.advertise = ch.advertise
			continue
		}
		toJoin = append(toJoin, ch)
	}
	d.mu.Unlock()
	for _, ch := range toJoin {
		topic, err := d.svc.deps.Host.PubSub().Join(ch.topicName)
		if err != nil {
			d.svc.logger.Warn("source discovery join failed", "err", err)
			continue
		}
		sub, err := topic.Subscribe()
		if err != nil {
			_ = topic.Close()
			d.svc.logger.Warn("source discovery subscribe failed", "err", err)
			continue
		}
		ch.topic = topic
		ch.sub = sub
		d.mu.Lock()
		d.channels[ch.key] = ch
		d.wg.Add(1)
		d.mu.Unlock()
		go func(ch *discoveryChannel) {
			defer d.wg.Done()
			d.readLoop(ctx, ch)
		}(ch)
	}
}

func containsGroup(ids []string, id string) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

func (d *discoveryManager) readLoop(ctx context.Context, ch *discoveryChannel) {
	for {
		msg, err := ch.sub.Next(ctx)
		if err != nil {
			return
		}
		if msg == nil || msg.GetFrom() == d.svc.deps.Host.PeerID() {
			continue
		}
		d.handleMessage(ch, msg.GetData(), msg.GetFrom(), d.svc.clock().UTC())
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
	if !d.svc.cfg.Enabled {
		return
	}
	d.mu.Lock()
	channels := make([]*discoveryChannel, 0, len(d.channels))
	for _, ch := range d.channels {
		if ch.advertise {
			channels = append(channels, ch)
		}
	}
	d.mu.Unlock()
	for _, ch := range channels {
		ttl := discoveryMaxTTL
		adv, err := d.svc.buildAdvertisement(ch.scope, ch.groupID, ttl)
		if err != nil {
			d.svc.logger.Warn("source discovery sign failed", "err", err)
			continue
		}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(adv)
		if err != nil {
			continue
		}
		if err := ch.topic.Publish(ctx, raw); err != nil {
			if ctx.Err() == nil {
				d.svc.logger.Debug("source discovery publish failed", "err", err)
			}
			continue
		}
		if ch.scope == pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP {
			d.mu.Lock()
			d.lastPublish[ch.groupID] = d.svc.clock().UTC()
			d.mu.Unlock()
		}
	}
}

func (d *discoveryManager) handleMessage(ch *discoveryChannel, data []byte, from peer.ID, now time.Time) {
	if ch == nil || len(data) == 0 || len(data) > discoveryMaxMessageBytes {
		return
	}
	adv := &pbv1.DebridSourceAdvertisement{}
	if err := proto.Unmarshal(data, adv); err != nil {
		return
	}
	validated, err := validateAdvertisement(adv, from, now, ch.scope, discoveryMaxTTL)
	if err != nil {
		return
	}
	if ch.scope == pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP && validated.GetGroupId() != ch.groupID {
		return
	}
	key := discoveryCacheKey(validated)
	d.mu.Lock()
	defer d.mu.Unlock()
	if last, ok := d.lastSeen[key]; ok && now.Sub(last) < discoveryMinInterval {
		return
	}
	d.lastSeen[key] = now
	d.cache[key] = validated
	d.evictLocked(now)
}

func discoveryCacheKey(p *pbv1.DiscoveredSourcePeer) string {
	return p.GetPeerId() + "\x00" + p.GetScope().String() + "\x00" + p.GetGroupId()
}

func (d *discoveryManager) evictLocked(now time.Time) {
	for key, p := range d.cache {
		if p.GetExpiresAtMs() <= now.UnixMilli() {
			delete(d.cache, key)
		}
	}
	for len(d.cache) > discoveryMaxCache {
		victim := ""
		var oldest int64
		for key, p := range d.cache {
			if victim == "" || p.GetIssuedAtMs() < oldest {
				victim, oldest = key, p.GetIssuedAtMs()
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
		if out[i].GetScope() != out[j].GetScope() {
			return out[i].GetScope() < out[j].GetScope()
		}
		if out[i].GetGroupId() != out[j].GetGroupId() {
			return out[i].GetGroupId() < out[j].GetGroupId()
		}
		return out[i].GetPeerId() < out[j].GetPeerId()
	})
	return out
}

func (d *discoveryManager) addGrant(adv *pbv1.DiscoveredSourcePeer) {
	d.mu.Lock()
	d.cache[discoveryCacheKey(adv)] = adv
	d.evictLocked(time.Now().UTC())
	d.mu.Unlock()
}

// buildAdvertisement creates and signs one advertisement for this daemon.
func (s *Service) buildAdvertisement(scope pbv1.DebridSourceAdScope, groupID string, ttl time.Duration) (*pbv1.DebridSourceAdvertisement, error) {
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
		GroupId:      strings.TrimSpace(groupID),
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
// and TTL bounds. expectedScope restricts which scope a transport accepts.
func validateAdvertisement(adv *pbv1.DebridSourceAdvertisement, from peer.ID, now time.Time, expectedScope pbv1.DebridSourceAdScope, maxTTL time.Duration) (*pbv1.DiscoveredSourcePeer, error) {
	if adv == nil || adv.GetVersion() != discoveryVersion {
		return nil, errors.New("source discovery: unsupported advertisement")
	}
	if expectedScope != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL &&
		expectedScope != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP &&
		expectedScope != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT {
		return nil, errors.New("source discovery: invalid expected scope")
	}
	if adv.GetScope() != expectedScope {
		return nil, errors.New("source discovery: scope mismatch")
	}
	if expectedScope == pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP && strings.TrimSpace(adv.GetGroupId()) == "" {
		return nil, errors.New("source discovery: missing group id")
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
		GroupId:      adv.GetGroupId(),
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

// groupChannels reports one deterministic entry per configured group, including
// groups whose topic could not be joined. It never exposes the derived topic
// name or any secret.
func (d *discoveryManager) groupChannels(ctx context.Context) []GroupDiscoveryChannel {
	d.mu.Lock()
	groups := make([]string, 0, len(d.discoveryGroups)+len(d.advertiseGroups))
	seen := make(map[string]struct{}, len(d.discoveryGroups)+len(d.advertiseGroups))
	for _, list := range [][]string{d.discoveryGroups, d.advertiseGroups} {
		for _, id := range list {
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			groups = append(groups, id)
		}
	}
	channels := make(map[string]*discoveryChannel, len(d.channels))
	for key, ch := range d.channels {
		channels[key] = ch
	}
	lastPublish := make(map[string]time.Time, len(d.lastPublish))
	for id, at := range d.lastPublish {
		lastPublish[id] = at
	}
	d.mu.Unlock()
	sort.Strings(groups)
	out := make([]GroupDiscoveryChannel, 0, len(groups))
	for _, groupID := range groups {
		entry := GroupDiscoveryChannel{GroupID: groupID}
		ch := channels["group:"+groupID]
		if ch != nil {
			entry.TopicJoined = ch.sub != nil
			entry.Advertising = ch.advertise
		}
		if at, ok := lastPublish[groupID]; ok {
			entry.LastPublish = at
		}
		if d.svc == nil || d.svc.deps.Groups == nil {
			entry.State = "unavailable"
			entry.Reason = "groups_unavailable"
			out = append(out, entry)
			continue
		}
		_, topicDerived := d.svc.deps.Groups.SourceDiscoveryTopic(ctx, groupID)
		entry.TopicDerived = topicDerived
		joined, hasSecret := topicDerived, topicDerived
		if sp, ok := d.svc.deps.Groups.(GroupDiscoveryStatusProvider); ok {
			joined, hasSecret, _ = sp.SourceDiscoveryGroupStatus(ctx, groupID)
		}
		switch {
		case entry.TopicJoined && entry.Advertising:
			entry.State = "active"
		case entry.TopicJoined:
			entry.State = "joined"
		case !joined:
			entry.State = "unavailable"
			entry.Reason = "not_joined"
		case !hasSecret:
			entry.State = "unavailable"
			entry.Reason = "no_secret"
		case !topicDerived:
			entry.State = "unavailable"
			entry.Reason = "topic_unavailable"
		default:
			entry.State = "inactive"
			entry.Reason = "topic_not_joined"
		}
		out = append(out, entry)
	}
	return out
}

// GroupDiscoveryChannels returns the per-group runtime discovery state.
func (s *Service) GroupDiscoveryChannels(ctx context.Context) []GroupDiscoveryChannel {
	if s == nil || s.discovery == nil {
		return nil
	}
	return s.discovery.groupChannels(ctx)
}

// DiscoveryConfig returns the live discovery preferences and consent warnings.
func (s *Service) DiscoveryConfig() DiscoveryConfig {
	if s == nil || s.discovery == nil {
		return DiscoveryConfig{}
	}
	d := s.discovery
	d.mu.Lock()
	defer d.mu.Unlock()
	return DiscoveryConfig{
		DiscoverGlobal:  d.discoverGlobal,
		AdvertiseGlobal: d.advertiseGlobal,
		DiscoveryGroups: append([]string(nil), d.discoveryGroups...),
		AdvertiseGroups: append([]string(nil), d.advertiseGroups...),
	}
}

// SetDiscoveryConfig applies discovery preferences live and starts/stops topics.
func (s *Service) SetDiscoveryConfig(discoverGlobal, advertiseGlobal bool, discoveryGroups, advertiseGroups []string) DiscoveryConfig {
	if s == nil || s.discovery == nil {
		return DiscoveryConfig{}
	}
	d := s.discovery
	discoveryGroups = normalizeGroupIDs(discoveryGroups)
	advertiseGroups = normalizeGroupIDs(advertiseGroups)
	d.mu.Lock()
	d.discoverGlobal = discoverGlobal
	d.advertiseGlobal = advertiseGlobal
	d.discoveryGroups = discoveryGroups
	d.advertiseGroups = advertiseGroups
	started := d.started
	anyScope := discoverGlobal || advertiseGlobal || len(discoveryGroups) > 0 || len(advertiseGroups) > 0
	d.mu.Unlock()
	if !started && anyScope {
		d.start(s.ctx)
		return s.DiscoveryConfig()
	}
	if !anyScope {
		d.stop()
		return s.DiscoveryConfig()
	}
	d.syncChannels(s.ctx)
	return s.DiscoveryConfig()
}

// ListDiscoveredSourcePeers returns verified, unexpired advertisements.
func (s *Service) ListDiscoveredSourcePeers(includeGrants bool) []*pbv1.DiscoveredSourcePeer {
	if s == nil || s.discovery == nil {
		return nil
	}
	return s.discovery.list(includeGrants, s.clock().UTC())
}

// CreateSourcePeerGrant signs a direct (out-of-band) advertisement.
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
	adv, err := s.buildAdvertisement(pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT, "", ttl)
	if err != nil {
		return "", 0, err
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(adv)
	if err != nil {
		return "", 0, err
	}
	return base64.RawURLEncoding.EncodeToString(raw), adv.GetExpiresAtMs(), nil
}

// ImportSourcePeerGrant verifies an out-of-band grant and caches it.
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
	from, err := peer.Decode(strings.TrimSpace(adv.GetPeerId()))
	if err != nil {
		return nil, errors.New("invalid source peer grant")
	}
	validated, err := validateAdvertisement(adv, from, s.clock().UTC(),
		pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT, discoveryGrantMaxTTL)
	if err != nil {
		return nil, fmt.Errorf("verify source peer grant: %w", err)
	}
	s.discovery.addGrant(validated)
	return validated, nil
}
