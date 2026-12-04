package data

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func newM13Engine(t *testing.T, extraTrackers []string, enablePublicTrackers bool) *SwarmEngine {
	t.Helper()
	tmp := t.TempDir()
	id, err := ppcrypto.GenerateIdentity("m13-engine", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	auth, err := NewAuthTransport(nil, AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         filepath.Join(tmp, "manifests"),
		StreamCacheDir:       filepath.Join(tmp, "stream_cache"),
		Auth:                 auth,
		Groups:               &staticGroupProvider{groups: map[string]*GroupContext{}},
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: enablePublicTrackers,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
		ExtraTrackers:        extraTrackers,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func newM13Seeder(t *testing.T) (*torrent.Client, func(name string, size int) (v1Hex, magnet, filePath string, payload []byte)) {
	t.Helper()
	seederDir := filepath.Join(t.TempDir(), "seeder")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("MkdirAll seeder: %v", err)
	}
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = seederDir
	cfg.DefaultStorage = newDownloadStorage(seederDir)
	cfg.SetListenAddr("127.0.0.1:0")
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebtorrent = true
	cfg.NoDefaultPortForwarding = true
	cfg.DisableAcceptRateLimiting = true
	cfg.Seed = true
	cfg.NoUpload = false
	cfg.Slogger = slog.New(slog.DiscardHandler)

	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("seeder NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	var seederAddr string
	for _, a := range client.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			seederAddr = tcp.String()
			break
		}
	}
	if seederAddr == "" {
		t.Fatal("seeder did not expose a TCP listen address")
	}

	return client, func(name string, size int) (string, string, string, []byte) {
		t.Helper()
		payload := make([]byte, size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
		root := filepath.Join(seederDir, name+"-root")
		if err := os.MkdirAll(root, 0o750); err != nil {
			t.Fatalf("MkdirAll root: %v", err)
		}
		filePath := filepath.Join(root, name)
		if err := os.WriteFile(filePath, payload, 0o640); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		info := metainfo.Info{PieceLength: 16 * 1024}
		if err := info.BuildFromFilePath(filePath); err != nil {
			t.Fatalf("BuildFromFilePath: %v", err)
		}
		infoBytes, err := bencode.Marshal(info)
		if err != nil {
			t.Fatalf("bencode.Marshal: %v", err)
		}
		mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
		spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
		if err != nil {
			t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
		}
		spec.Storage = newDownloadStorage(root)
		tor, _, err := client.AddTorrentSpec(spec)
		if err != nil {
			t.Fatalf("seeder AddTorrentSpec: %v", err)
		}
		<-tor.GotInfo()
		tor.VerifyDataContext(context.Background())
		v1Hex := mi.HashInfoBytes().HexString()
		magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=%s&x.pe=%s", v1Hex, name, seederAddr)
		return v1Hex, magnet, filePath, payload
	}
}

func buildM13Metainfo(t *testing.T, announceList [][]string) *metainfo.MetaInfo {
	t.Helper()
	payload := make([]byte, 32*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	filePath := filepath.Join(t.TempDir(), "fixture.bin")
	if err := os.WriteFile(filePath, payload, 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(filePath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode.Marshal: %v", err)
	}
	return &metainfo.MetaInfo{InfoBytes: infoBytes, AnnounceList: announceList}
}

func writeM13CachedMetainfo(t *testing.T, dir, name string, mi *metainfo.MetaInfo) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("MkdirAll manifests: %v", err)
	}
	f, err := os.Create(filepath.Join(dir, name+".torrent"))
	if err != nil {
		t.Fatalf("Create cached metainfo: %v", err)
	}
	if err := mi.Write(f); err != nil {
		_ = f.Close()
		t.Fatalf("write cached metainfo: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close cached metainfo: %v", err)
	}
}

func TestM13ParseFallbackEligibility(t *testing.T) {
	t.Parallel()

	mi := buildM13Metainfo(t, nil)
	hash := mi.HashInfoBytes().HexString()
	fallback := []string{"https://fallback.invalid/announce"}

	t.Run("fallback when request and cache are empty", func(t *testing.T) {
		t.Parallel()
		engine := newM13Engine(t, fallback, true)
		parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: hash})
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed.fallbackTrackerTiers) != 1 || parsed.fallbackTrackerTiers[0][0] != fallback[0] {
			t.Fatalf("fallback tiers = %v", parsed.fallbackTrackerTiers)
		}
	})

	t.Run("request trackers suppress fallback", func(t *testing.T) {
		t.Parallel()
		engine := newM13Engine(t, fallback, true)
		parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{
			InfoHash: hash,
			Trackers: []string{"https://request.invalid/announce"},
		})
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed.fallbackTrackerTiers) != 0 {
			t.Fatalf("fallback should be suppressed, got %v", parsed.fallbackTrackerTiers)
		}
	})

	t.Run("cached metainfo suppresses fallback and is returned", func(t *testing.T) {
		t.Parallel()
		engine := newM13Engine(t, fallback, true)
		mi := buildM13Metainfo(t, [][]string{{"https://cached.invalid/announce"}})
		hash := mi.HashInfoBytes().HexString()
		writeM13CachedMetainfo(t, filepath.Join(filepath.Dir(engine.manifestsDir), "manifests"), hash, mi)
		parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: hash})
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed.fallbackTrackerTiers) != 0 {
			t.Fatalf("cached metainfo must suppress fallback, got %v", parsed.fallbackTrackerTiers)
		}
		got := flattenTrackerTiers(parsed.spec.Trackers)
		if len(got) != 1 || got[0] != "https://cached.invalid/announce" {
			t.Fatalf("cached trackers = %v", got)
		}
	})

	t.Run("private client suppresses fallback", func(t *testing.T) {
		t.Parallel()
		engine := newM13Engine(t, fallback, true)
		mi := buildM13Metainfo(t, nil)
		hash := mi.HashInfoBytes().HexString()
		spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
		if err != nil {
			t.Fatalf("spec: %v", err)
		}
		spec.DisallowDataDownload = true
		spec.DisallowDataUpload = true
		if _, _, err := engine.privateClient.AddTorrentSpec(spec); err != nil {
			t.Fatalf("add private torrent: %v", err)
		}
		parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: hash})
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed.fallbackTrackerTiers) != 0 {
			t.Fatalf("private-owned hash must suppress fallback, got %v", parsed.fallbackTrackerTiers)
		}
	})

	t.Run("disabled public trackers suppress fallback", func(t *testing.T) {
		t.Parallel()
		engine := newM13Engine(t, fallback, false)
		parsed, err := engine.parseExternalTorrentSpec(ExternalTorrentRequest{InfoHash: hash})
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if len(parsed.fallbackTrackerTiers) != 0 {
			t.Fatalf("disabled trackers must suppress fallback, got %v", parsed.fallbackTrackerTiers)
		}
	})
}

func TestM13PureParserFallbackArgument(t *testing.T) {
	t.Parallel()
	mi := buildM13Metainfo(t, nil)
	hash := mi.HashInfoBytes().HexString()

	parsed, err := parseExternalTorrentSpec(
		ExternalTorrentRequest{InfoHash: hash},
		[]string{"https://fallback.invalid/announce"},
	)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(parsed.fallbackTrackerTiers) != 1 || parsed.fallbackTrackerTiers[0][0] != "https://fallback.invalid/announce" {
		t.Fatalf("fallback tiers = %v", parsed.fallbackTrackerTiers)
	}

	parsed, err = parseExternalTorrentSpec(
		ExternalTorrentRequest{InfoHash: hash, Trackers: []string{"https://request.invalid/announce"}},
		[]string{"https://fallback.invalid/announce"},
	)
	if err != nil {
		t.Fatalf("parse request: %v", err)
	}
	if len(parsed.fallbackTrackerTiers) != 0 {
		t.Fatalf("request trackers must suppress fallback, got %v", parsed.fallbackTrackerTiers)
	}
}

func TestM13InspectResponseUsesRequestAndCachedMetainfoOnly(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const fallbackURL = "http://127.0.0.1:1/fallback"
	engine := newM13Engine(t, []string{fallbackURL}, true)
	_, seed := newM13Seeder(t)
	hash, magnet, filePath, payload := seed("m13-track.flac", 32*1024)
	_ = hash
	_ = filePath
	_ = payload

	opened, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{MagnetURI: magnet}, 0)
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	if opened.InfoHash != hash {
		t.Fatalf("opened hash = %q, want %q", opened.InfoHash, hash)
	}

	// The fallback is applied to the live external swarm.
	var liveTrackers []string
	for _, tor := range engine.publicClient.Torrents() {
		if tor.InfoHash().HexString() == hash {
			mi := tor.Metainfo()
			liveTrackers = flattenTrackerTiers(mi.UpvertedAnnounceList())
		}
	}
	foundFallback := false
	for _, tr := range liveTrackers {
		if tr == fallbackURL {
			foundFallback = true
		}
	}
	if !foundFallback {
		t.Fatalf("live external swarm trackers = %v, want fallback %q", liveTrackers, fallbackURL)
	}

	// The inspect response must not expose the operator fallback.
	inspect, err := engine.InspectExternalTorrent(ctx, ExternalTorrentRequest{MagnetURI: magnet, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("InspectExternalTorrent: %v", err)
	}
	if len(inspect.Trackers) != 0 {
		t.Fatalf("inspect response exposed configured fallback: %v", inspect.Trackers)
	}

	// Request-supplied trackers are applied to a brand-new external swarm but
	// must never leak to a later inspect response that did not ask for them.
	hash2, magnet2, _, _ := seed("m13-track2.flac", 32*1024)
	if _, err := engine.OpenExternalPublicStream(ctx, ExternalTorrentRequest{
		MagnetURI: magnet2,
		Trackers:  []string{"http://127.0.0.1:1/request"},
	}, 0); err != nil {
		t.Fatalf("OpenExternalPublicStream request tracker: %v", err)
	}
	foundRequest := false
	for _, tor := range engine.publicClient.Torrents() {
		if tor.InfoHash().HexString() == hash2 {
			mi := tor.Metainfo()
			live := flattenTrackerTiers(mi.UpvertedAnnounceList())
			for _, tr := range live {
				if tr == "http://127.0.0.1:1/request" {
					foundRequest = true
				}
			}
		}
	}
	if !foundRequest {
		t.Fatal("request tracker was not applied to the brand-new external swarm")
	}
	inspect2, err := engine.InspectExternalTorrent(ctx, ExternalTorrentRequest{MagnetURI: magnet2, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("InspectExternalTorrent second: %v", err)
	}
	for _, tr := range inspect2.Trackers {
		if tr == "http://127.0.0.1:1/request" {
			t.Fatalf("prior request tracker leaked into a later inspect response: %v", inspect2.Trackers)
		}
	}
	_ = hash2
}

func TestM13InspectReturnsCachedMetainfoTrackers(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	engine := newM13Engine(t, nil, true)
	mi := buildM13Metainfo(t, [][]string{{"https://cached.invalid/announce"}, {"https://tier2.invalid/announce"}})
	hash := mi.HashInfoBytes().HexString()
	writeM13CachedMetainfo(t, engine.manifestsDir, hash, mi)

	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("spec: %v", err)
	}
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = true
	if _, _, err := engine.publicClient.AddTorrentSpec(spec); err != nil {
		t.Fatalf("add known public torrent: %v", err)
	}

	res, err := engine.InspectExternalTorrent(ctx, ExternalTorrentRequest{InfoHash: hash, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("InspectExternalTorrent: %v", err)
	}
	want := []string{"https://cached.invalid/announce", "https://tier2.invalid/announce"}
	if strings.Join(res.Trackers, ",") != strings.Join(want, ",") {
		t.Fatalf("trackers = %v, want %v", res.Trackers, want)
	}
}

func TestM13DebridSpecExcludesRequestTrackers(t *testing.T) {
	t.Parallel()
	engine := newM13Engine(t, nil, true)
	mi := buildM13Metainfo(t, [][]string{{"https://manifest.invalid/announce"}})
	hash := mi.HashInfoBytes().HexString()
	writeM13CachedMetainfo(t, engine.manifestsDir, hash, mi)

	parsed, err := parseExternalTorrentSpec(ExternalTorrentRequest{
		InfoHash: hash,
		Trackers: []string{"https://request.invalid/announce"},
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(parsed.requestTrackers) != 1 || parsed.requestTrackers[0] != "https://request.invalid/announce" {
		t.Fatalf("request trackers = %v, want the request-supplied tracker kept separate", parsed.requestTrackers)
	}
	spec, err := engine.buildDebridTorrentSpec(parsed, "fixture")
	if err != nil {
		t.Fatalf("buildDebridTorrentSpec: %v", err)
	}
	got := flattenTrackerTiers(spec.Trackers)
	// Request-supplied trackers are applied only by addExternalPublicTorrent to a
	// brand-new external swarm, never by the Debrid spec builder.
	for _, tr := range got {
		if tr == "https://request.invalid/announce" {
			t.Fatalf("request tracker leaked into Debrid torrent spec: %v", got)
		}
	}
	if len(got) != 1 || got[0] != "https://manifest.invalid/announce" {
		t.Fatalf("Debrid spec trackers = %v, want only the cached manifest tracker", got)
	}
}

func TestM13FallbackNeverMergedIntoExistingPublicTorrent(t *testing.T) {
	t.Parallel()

	const fallbackURL = "https://fallback.invalid/announce"
	const groupURL = "https://group.invalid/announce"
	engine := newM13Engine(t, []string{fallbackURL}, true)
	mi := buildM13Metainfo(t, [][]string{{groupURL}})

	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("spec: %v", err)
	}
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = true
	existing, _, err := engine.publicClient.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("add existing public torrent: %v", err)
	}

	parsed := &parsedExternalTorrent{
		spec: &torrent.TorrentSpec{
			AddTorrentOpts: torrent.AddTorrentOpts{InfoHash: mi.HashInfoBytes()},
		},
		fallbackTrackerTiers: [][]string{{fallbackURL}},
		requestedHash:        mi.HashInfoBytes().HexString(),
		shortHash:            mi.HashInfoBytes(),
	}
	_, isNew, err := engine.addExternalPublicTorrent(parsed.spec, parsed)
	if err != nil {
		t.Fatalf("addExternalPublicTorrent: %v", err)
	}
	if isNew {
		t.Fatal("expected existing public torrent, got isNew=true")
	}

	live := existing.Metainfo()
	got := flattenTrackerTiers(live.UpvertedAnnounceList())
	for _, trackerURL := range got {
		if trackerURL == fallbackURL {
			t.Fatalf("configured fallback merged into existing public torrent: %v", got)
		}
	}
	foundGroup := false
	for _, trackerURL := range got {
		if trackerURL == groupURL {
			foundGroup = true
		}
	}
	if !foundGroup {
		t.Fatalf("group tracker missing after helper call: %v", got)
	}
}
