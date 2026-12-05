package source

import (
	"context"
	"strings"
	"testing"
	"time"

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
