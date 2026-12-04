package data

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func newM14GuardEngine(t *testing.T) *SwarmEngine {
	t.Helper()
	tmp := t.TempDir()
	id, err := ppcrypto.GenerateIdentity("m14-guard-engine", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	auth, err := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:                id,
		ManifestsDir:            filepath.Join(tmp, "manifests"),
		StreamCacheDir:          filepath.Join(tmp, "stream_cache"),
		Auth:                    auth,
		Groups:                  &staticGroupProvider{groups: map[string]*GroupContext{}},
		PublicListenAddr:        "127.0.0.1:0",
		EnablePublicDHT:         false,
		EnablePublicTrackers:    false,
		EnablePublicPEX:         false,
		DisablePublicUTP:        true,
		DisablePublicIPv6:       true,
		AllowLoopbackDebridHTTP: true,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

// liveExternalAnnounceTrackers returns the flat announce list of the live
// publicClient torrent matching infoHashHex.
func liveExternalAnnounceTrackers(t *testing.T, engine *SwarmEngine, infoHashHex string) []string {
	t.Helper()
	for _, tor := range engine.publicClient.Torrents() {
		if tor.InfoHash().HexString() == infoHashHex {
			mi := tor.Metainfo()
			return flattenTrackerTiers(mi.UpvertedAnnounceList())
		}
	}
	t.Fatalf("live publicClient torrent %s not found", infoHashHex)
	return nil
}

func containsTracker(trackers []string, want string) bool {
	for _, tr := range trackers {
		if tr == want {
			return true
		}
	}
	return false
}

// TestM14GroupMergeGuard is the G6 mandatory regression test. A public/hybrid
// group torrent H with tracker G already lives on publicClient. Inspect, open,
// and a failing Debrid open for H must never merge the request-supplied tracker
// M into the live torrent, while G remains. The inspect response still echoes M
// for client attribution (G1).
func TestM14GroupMergeGuard(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const (
		groupTracker   = "https://group.invalid/announce"
		requestTracker = "https://request.invalid/announce"
	)

	engine := newM14GuardEngine(t)
	mi := buildM13Metainfo(t, [][]string{{groupTracker}})
	hash := mi.HashInfoBytes().HexString()

	// Pre-create the group-owned public/hybrid torrent H with tracker G.
	groupSpec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	groupSpec.DisallowDataDownload = true
	groupSpec.DisallowDataUpload = true
	groupTorrent, _, err := engine.publicClient.AddTorrentSpec(groupSpec)
	if err != nil {
		t.Fatalf("pre-create group torrent: %v", err)
	}
	<-groupTorrent.GotInfo()

	assertGuard := func(stage string) {
		t.Helper()
		live := liveExternalAnnounceTrackers(t, engine, hash)
		if !containsTracker(live, groupTracker) {
			t.Fatalf("%s: group tracker G missing from live announce list: %v", stage, live)
		}
		if containsTracker(live, requestTracker) {
			t.Fatalf("%s: request tracker M merged into the live group torrent: %v", stage, live)
		}
	}
	assertGuard("setup")

	// 1. InspectExternalTorrent must not merge M; it may echo M for attribution.
	inspect, err := engine.InspectExternalTorrent(ctx, ExternalTorrentRequest{
		InfoHash: hash,
		Trackers: []string{requestTracker},
		Timeout:  10 * time.Second,
	})
	if err != nil {
		t.Fatalf("InspectExternalTorrent: %v", err)
	}
	if !containsTracker(inspect.Trackers, requestTracker) {
		t.Fatalf("inspect response must echo the request tracker for attribution, got %v", inspect.Trackers)
	}
	assertGuard("inspect")

	// 2. OpenExternalPublicStream for the existing group swarm must not merge M.
	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{
		InfoHash: hash,
		Trackers: []string{requestTracker},
	}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	assertGuard("open")

	// 3. A failing Debrid open must return the conflict without merging M first.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const size = 32 * 1024
		w.Header().Set("Content-Length", strconv.Itoa(size))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(make([]byte, size))
	}))
	defer srv.Close()

	_, err = engine.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  hash,
		FileIndex: 0,
		FilePath:  "fixture.bin",
		SizeBytes: 32 * 1024,
		HTTPSURL:  srv.URL + "/source",
	})
	if !errors.Is(err, ErrDebridTorrentConflict) {
		t.Fatalf("OpenDebridPublicStream error = %v, want ErrDebridTorrentConflict", err)
	}
	assertGuard("debrid")
}

// TestM14NewExternalSwarmReceivesRequestTrackers proves the guard is additive:
// a brand-new external public swarm still receives request-supplied trackers.
func TestM14NewExternalSwarmReceivesRequestTrackers(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	const requestTracker = "https://request.invalid/announce"

	engine := newM14GuardEngine(t)
	_, seed := newM13Seeder(t)
	hash, magnet, _, _ := seed("m14-new-swarm.flac", 32*1024)

	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{
		MagnetURI: magnet,
		Trackers:  []string{requestTracker},
	}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}

	live := liveExternalAnnounceTrackers(t, engine, hash)
	if !containsTracker(live, requestTracker) {
		t.Fatalf("brand-new external swarm did not receive the request tracker: %v", live)
	}
}

// TestM14ExistingExternalSwarmIgnoresLaterRequestTrackers verifies that once a
// torrent already exists on publicClient, a later request tracker is not merged.
func TestM14ExistingExternalSwarmIgnoresLaterRequestTrackers(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	const (
		firstRequestTracker  = "https://request-one.invalid/announce"
		secondRequestTracker = "https://request-two.invalid/announce"
	)

	engine := newM14GuardEngine(t)
	_, seed := newM13Seeder(t)
	hash, magnet, _, _ := seed("m14-existing-swarm.flac", 32*1024)

	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{
		MagnetURI: magnet,
		Trackers:  []string{firstRequestTracker},
	}, 0); err != nil {
		t.Fatalf("first OpenExternalPublicStream: %v", err)
	}

	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{
		MagnetURI: magnet,
		Trackers:  []string{secondRequestTracker},
	}, 0); err != nil {
		t.Fatalf("second OpenExternalPublicStream: %v", err)
	}

	live := liveExternalAnnounceTrackers(t, engine, hash)
	if !containsTracker(live, firstRequestTracker) {
		t.Fatalf("first request tracker missing from the new external swarm: %v", live)
	}
	if containsTracker(live, secondRequestTracker) {
		t.Fatalf("later request tracker merged into an existing external swarm: %v", live)
	}
}
