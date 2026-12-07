package source

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM18_3GrantRoundTripAndTamperRejection(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	a := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, retention, "grant-a")
	b := startSourceNode(t, Config{}, transfers, newFakeRetention(), "grant-b")

	grant, expiresAt, err := a.svc.CreateSourcePeerGrant(0)
	if err != nil {
		t.Fatalf("CreateSourcePeerGrant: %v", err)
	}
	if grant == "" || expiresAt <= time.Now().UnixMilli() {
		t.Fatalf("grant = %q expires=%d", grant, expiresAt)
	}
	peerAd, err := b.svc.ImportSourcePeerGrant(grant)
	if err != nil {
		t.Fatalf("ImportSourcePeerGrant: %v", err)
	}
	if peerAd.GetPeerId() != a.host.PeerID().String() || !peerAd.GetVerified() ||
		peerAd.GetScope() != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GRANT {
		t.Fatalf("imported peer = %+v", peerAd)
	}
	if got := b.svc.ListDiscoveredSourcePeers(true); len(got) != 1 {
		t.Fatalf("discovered grants = %+v", got)
	}
	if got := b.svc.ListDiscoveredSourcePeers(false); len(got) != 0 {
		t.Fatalf("grants must be excluded without include_grants: %+v", got)
	}
	// Flip one signature character: verification must fail.
	tampered := []byte(grant)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := b.svc.ImportSourcePeerGrant(string(tampered)); err == nil {
		t.Fatal("tampered grant accepted")
	}
}

func TestM18_3GlobalDiscoveryAdvertisesAndVerifies(t *testing.T) {
	transfers := newFakeTransfers()
	oldInterval := discoveryPublishInterval
	discoveryPublishInterval = 100 * time.Millisecond
	t.Cleanup(func() { discoveryPublishInterval = oldInterval })
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open", DiscoverGlobal: true, AdvertiseGlobal: true}, transfers, newFakeRetention(), "ad-owner")
	viewer := startSourceNode(t, Config{DiscoverGlobal: true}, transfers, newFakeRetention(), "ad-viewer")
	viewer.connect(t, owner)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		peers := viewer.svc.ListDiscoveredSourcePeers(false)
		for _, p := range peers {
			if p.GetPeerId() == owner.host.PeerID().String() {
				if !p.GetVerified() || p.GetScope() != pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GLOBAL {
					t.Fatalf("advertised peer = %+v", p)
				}
				if strings.Contains(strings.Join(p.GetCapabilities(), ","), "provider") {
					t.Fatalf("advertisement leaks provider data: %+v", p)
				}
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("global discovery advertisement did not propagate")
}

func TestM18_3DiscoveryDisabledByDefault(t *testing.T) {
	node := startSourceNode(t, Config{Enabled: true, Policy: "open"}, newFakeTransfers(), newFakeRetention(), "ad-off")
	if got := node.svc.ListDiscoveredSourcePeers(true); len(got) != 0 {
		t.Fatalf("discovery cache must start empty: %+v", got)
	}
	cfg := node.svc.DiscoveryConfig()
	if cfg.DiscoverGlobal || cfg.AdvertiseGlobal {
		t.Fatalf("discovery defaults = %+v", cfg)
	}
	_ = context.Background()
}

type fakeGroupTopics struct {
	base string
	ok   bool
}

func (f fakeGroupTopics) SourceDiscoveryTopic(_ context.Context, groupID string) (string, bool) {
	if !f.ok {
		return "", false
	}
	return f.base + "/" + groupID, true
}

func TestM18_4GroupScopedDiscovery(t *testing.T) {
	oldInterval := discoveryPublishInterval
	discoveryPublishInterval = 100 * time.Millisecond
	t.Cleanup(func() { discoveryPublishInterval = oldInterval })
	provider := fakeGroupTopics{base: "/peerpolis/source-ad/1.0.0/group", ok: true}
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{
		Enabled: true, Policy: "open",
		DiscoveryGroups: []string{"group-1"}, AdvertiseGroups: []string{"group-1"},
	}, transfers, newFakeRetention(), "group-owner",
		func(d *Deps) { d.Groups = provider })
	viewer := startSourceNode(t, Config{DiscoveryGroups: []string{"group-1"}}, transfers, newFakeRetention(), "group-viewer",
		func(d *Deps) { d.Groups = provider })
	viewer.connect(t, owner)
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range viewer.svc.ListDiscoveredSourcePeers(false) {
			if p.GetPeerId() == owner.host.PeerID().String() &&
				p.GetScope() == pbv1.DebridSourceAdScope_DEBRID_SOURCE_AD_SCOPE_GROUP &&
				p.GetGroupId() == "group-1" && p.GetVerified() {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("group-scoped advertisement did not propagate")
}

func TestM18_4GroupScopeRequiresTopicProvider(t *testing.T) {
	node := startSourceNode(t, Config{Enabled: true, Policy: "open", DiscoveryGroups: []string{"g"}}, newFakeTransfers(), newFakeRetention(), "group-none")
	cfg := node.svc.DiscoveryConfig()
	if len(cfg.DiscoveryGroups) != 1 {
		t.Fatalf("config groups = %+v", cfg)
	}
	if got := node.svc.ListDiscoveredSourcePeers(true); len(got) != 0 {
		t.Fatalf("no discovery expected without provider: %+v", got)
	}
}

type fakeGroupStateProvider struct {
	base    string
	joined  map[string]bool
	secrets map[string]bool
}

func (f fakeGroupStateProvider) SourceDiscoveryTopic(_ context.Context, groupID string) (string, bool) {
	if !f.joined[groupID] || !f.secrets[groupID] {
		return "", false
	}
	return f.base + "/" + groupID, true
}

func (f fakeGroupStateProvider) SourceDiscoveryGroupStatus(_ context.Context, groupID string) (joined, hasSecret, exists bool) {
	return f.joined[groupID], f.secrets[groupID], true
}

func TestM18_4_2GroupChannelStates(t *testing.T) {
	provider := fakeGroupStateProvider{
		base: "/peerpolis/source-ad/1.0.0/group",
		joined: map[string]bool{
			"g-active": true, "g-listen": true, "g-nosecret": true,
		},
		secrets: map[string]bool{
			"g-active": true, "g-listen": true,
		},
	}
	node := startSourceNode(t, Config{
		Enabled: true, Policy: "open",
		DiscoveryGroups: []string{"g-active", "g-listen", "g-nosecret", "g-missing"},
		AdvertiseGroups: []string{"g-active"},
	}, newFakeTransfers(), newFakeRetention(), "channels",
		func(d *Deps) { d.Groups = provider })

	states := node.svc.GroupDiscoveryChannels(context.Background())
	if len(states) != 4 {
		t.Fatalf("states = %+v", states)
	}
	want := map[string]struct{ state, reason string }{
		"g-active":   {"active", ""},
		"g-listen":   {"joined", ""},
		"g-missing":  {"unavailable", "not_joined"},
		"g-nosecret": {"unavailable", "no_secret"},
	}
	for i, st := range states {
		if i > 0 && states[i-1].GroupID > st.GroupID {
			t.Fatalf("states not sorted: %+v", states)
		}
		wantState, ok := want[st.GroupID]
		if !ok {
			t.Fatalf("unexpected group %q", st.GroupID)
		}
		if st.State != wantState.state || st.Reason != wantState.reason {
			t.Fatalf("group %s = state %q reason %q, want %q/%q", st.GroupID, st.State, st.Reason, wantState.state, wantState.reason)
		}
		if st.GroupID != "g-active" && !st.LastPublish.IsZero() {
			t.Fatalf("group %s never published, want zero LastPublish, got %v", st.GroupID, st.LastPublish)
		}
	}
	for _, st := range states {
		if st.GroupID == "g-active" {
			if !st.TopicDerived || !st.TopicJoined || !st.Advertising {
				t.Fatalf("active channel = %+v", st)
			}
		}
	}
}

func TestM18_4_2EligibleButInactiveChannel(t *testing.T) {
	provider := fakeGroupStateProvider{
		base:   "/peerpolis/source-ad/1.0.0/group",
		joined: map[string]bool{"g-idle": true}, secrets: map[string]bool{"g-idle": true},
	}
	svc := &Service{deps: Deps{Groups: provider}, cfg: Config{Enabled: true}}
	dm := newDiscoveryManager(svc, Config{DiscoveryGroups: []string{"g-idle"}})
	states := dm.groupChannels(context.Background())
	if len(states) != 1 || states[0].State != "inactive" || states[0].Reason != "topic_not_joined" {
		t.Fatalf("inactive states = %+v", states)
	}
	if !states[0].TopicDerived || states[0].TopicJoined {
		t.Fatalf("inactive channel = %+v", states[0])
	}
	if !states[0].LastPublish.IsZero() {
		t.Fatalf("inactive channel LastPublish = %v, want zero", states[0].LastPublish)
	}
}

func TestM18_4_3LastPublishZeroUntilPublishSucceeds(t *testing.T) {
	provider := fakeGroupStateProvider{
		base: "/peerpolis/source-ad/1.0.0/group",
		joined: map[string]bool{
			"g-pub":    true,
			"g-listen": true,
		},
		secrets: map[string]bool{
			"g-pub":    true,
			"g-listen": true,
		},
	}
	// When source role is disabled, publishOnce skips publishing and LastPublish stays zero.
	disabled := startSourceNode(t, Config{
		Enabled:         false,
		DiscoveryGroups: []string{"g-pub", "g-listen"},
		AdvertiseGroups: []string{"g-pub"},
	}, newFakeTransfers(), newFakeRetention(), "disabled-pub",
		func(d *Deps) { d.Groups = provider })
	disabled.svc.discovery.publishOnce(context.Background())
	for _, st := range disabled.svc.GroupDiscoveryChannels(context.Background()) {
		if !st.LastPublish.IsZero() {
			t.Fatalf("disabled node channel %s LastPublish = %v, want zero", st.GroupID, st.LastPublish)
		}
	}

	// When enabled, publishOnce records a positive timestamp only after a
	// successful publish for g-pub, while g-listen (not advertising) and
	// g-missing (not joined) stay zero.
	fixedNow := time.Unix(1733616000, 0).UTC()
	id, err := ppcrypto.GenerateIdentity("enabled-pub", fixedNow, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	host, err := control.NewHost(context.Background(), id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	svc, err := New(Config{
		Enabled:         true,
		Policy:          "open",
		DiscoveryGroups: []string{"g-pub", "g-listen", "g-missing"},
		AdvertiseGroups: []string{"g-pub"},
	}, Deps{
		Host:          host,
		Identity:      id,
		Transfers:     newFakeTransfers(),
		Retention:     newFakeRetention(),
		ManifestsDir:  t.TempDir(),
		PublicBTAddrs: func() []string { return nil },
		Groups:        provider,
		Clock:         func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("New source service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	svc.discovery.syncChannels(context.Background())

	// Failed publish (closed topic) must not record LastPublish.
	svc.discovery.mu.Lock()
	closedCh := svc.discovery.channels["group:g-pub"]
	svc.discovery.mu.Unlock()
	if closedCh == nil || closedCh.topic == nil {
		t.Fatal("expected g-pub channel to be joined")
	}
	svc.discovery.closeChannel(closedCh)
	svc.discovery.publishOnce(context.Background())
	for _, st := range svc.GroupDiscoveryChannels(context.Background()) {
		if st.GroupID == "g-pub" && !st.LastPublish.IsZero() {
			t.Fatalf("failed publish recorded LastPublish = %v, want zero", st.LastPublish)
		}
	}

	// Re-open channel and verify successful publish sets LastPublish on g-pub only.
	svc.discovery.mu.Lock()
	delete(svc.discovery.channels, "group:g-pub")
	svc.discovery.mu.Unlock()
	svc.discovery.syncChannels(context.Background())
	svc.discovery.publishOnce(context.Background())
	states := svc.GroupDiscoveryChannels(context.Background())
	if len(states) != 3 {
		t.Fatalf("states = %+v", states)
	}
	for _, st := range states {
		switch st.GroupID {
		case "g-pub":
			if !st.LastPublish.Equal(fixedNow) || st.LastPublish.UnixMilli() != fixedNow.UnixMilli() {
				t.Fatalf("g-pub LastPublish = %v, want %v", st.LastPublish, fixedNow)
			}
		case "g-listen", "g-missing":
			if !st.LastPublish.IsZero() {
				t.Fatalf("%s LastPublish = %v, want zero", st.GroupID, st.LastPublish)
			}
		default:
			t.Fatalf("unexpected group %q", st.GroupID)
		}
	}
}
