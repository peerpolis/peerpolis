package data

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type m44DataFixture struct {
	t       *testing.T
	ctx     context.Context
	dataDir string
	node    *m2TestNode
	lib     *library.Service
}

func startM44NodeAt(t *testing.T, name, dataDir string) *m2TestNode {
	t.Helper()
	ctx := context.Background()
	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		t.Fatalf("ResolvePaths %s: %v", name, err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs %s: %v", name, err)
	}
	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity %s: %v", name, err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open %s: %v", name, err)
	}
	repo := storage.NewRepository(db)
	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost %s: %v", name, err)
	}
	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{AutoEnsureSelfGroup: false})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager %s: %v", name, err)
	}
	auth, err := NewAuthTransport(h.Raw(), AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewAuthTransport %s: %v", name, err)
	}
	engine, err := NewSwarmEngine(SwarmEngineConfig{
		Identity:                  id,
		ManifestsDir:              paths.ManifestsDir,
		StreamCacheDir:            paths.StreamCacheDir,
		Auth:                      auth,
		Groups:                    &testGroupContextProvider{gm: gm},
		PublishPEX:                gm.PublishPrivatePEX,
		PublicListenAddr:          "127.0.0.1:0",
		EnablePublicDHT:           false,
		EnablePublicTrackers:      false,
		EnablePublicPEX:           true,
		DisablePublicUTP:          true,
		DisablePublicIPv6:         true,
		AllowLoopbackDebridHTTP:   true,
		TransferTelemetryInterval: 25 * time.Millisecond,
	})
	if err != nil {
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewSwarmEngine %s: %v", name, err)
	}
	gm.SetPrivatePEXHandler(func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		_ = engine.AddGroupPeer(ctx, ann.GroupId, ann.InfoHashV2, PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		})
	})
	return &m2TestNode{
		t: t, dataDir: dataDir, identity: id, db: db, repo: repo,
		host: h, groups: gm, auth: auth, swarm: engine,
	}
}

func openM44Library(t *testing.T, node *m2TestNode, dataDir string) *library.Service {
	t.Helper()
	store, err := library.NewStore(node.db)
	if err != nil {
		t.Fatalf("library.NewStore: %v", err)
	}
	svc, err := library.New(filepath.Join(dataDir, "library"), store, library.Options{
		StoreUUID:  "m44-data-test-store",
		UserID:     "user-m44",
		Clock:      time.Now,
		StagingTTL: time.Hour,
		Logger:     slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}
	svc.SetSeedActivityProvider(node.swarm.LibrarySeedActive)
	node.swarm.SetLibraryResolver(svc)
	return svc
}

func newM44DataFixture(t *testing.T, name string) *m44DataFixture {
	t.Helper()
	dataDir := filepath.Join(t.TempDir(), name)
	node := startM44NodeAt(t, name, dataDir)
	lib := openM44Library(t, node, dataDir)
	return &m44DataFixture{t: t, ctx: context.Background(), dataDir: dataDir, node: node, lib: lib}
}

func (f *m44DataFixture) restart(name string) {
	f.t.Helper()
	if f.node != nil {
		f.node.stop()
		f.node = nil
	}
	f.node = startM44NodeAt(f.t, name, f.dataDir)
	f.lib = openM44Library(f.t, f.node, f.dataDir)
}

func (f *m44DataFixture) stop() {
	if f.node != nil {
		f.node.stop()
		f.node = nil
	}
}

func m44Payload(size int) []byte {
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		panic(err)
	}
	copy(payload[:4], "fLaC")
	return payload
}

type m44SeederFixture struct {
	name         string
	payloads     map[string][]byte
	v1Hex        string
	v2Hex        string
	canonical    string
	magnet       string
	metainfoRaw  []byte
	metainfo     *metainfo.MetaInfo
	seederClient *torrent.Client
	seederTor    *torrent.Torrent
	seederAddr   string
}

func newM44LocalBTClient(t *testing.T, dataDir string) *torrent.Client {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.DefaultStorage = newDownloadStorage(dataDir)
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
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("local BT NewClient: %v", err)
	}
	return cl
}

func localBTListenAddr(t *testing.T, cl *torrent.Client) string {
	t.Helper()
	for _, a := range cl.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			return tcp.String()
		}
	}
	t.Fatal("local BT client has no TCP listen addr")
	return ""
}

func startM44V1Seeder(t *testing.T, ctx context.Context, name string, payload []byte) *m44SeederFixture {
	t.Helper()
	seederDir := filepath.Join(t.TempDir(), "seeder-v1")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("mkdir seeder v1: %v", err)
	}
	filePath := filepath.Join(seederDir, name)
	if err := os.WriteFile(filePath, payload, 0o640); err != nil {
		t.Fatalf("write seeder v1 payload: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(filePath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	raw, err := encodeMetaInfo(mi)
	if err != nil {
		t.Fatalf("encode v1 metainfo: %v", err)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr v1: %v", err)
	}
	spec.Storage = newDownloadStorage(seederDir)
	cl := newM44LocalBTClient(t, seederDir)
	t.Cleanup(func() { cl.Close() })
	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder add v1: %v", err)
	}
	<-tor.GotInfo()
	if err := tor.VerifyDataContext(ctx); err != nil {
		t.Fatalf("seeder verify v1: %v", err)
	}
	addr := localBTListenAddr(t, cl)
	v1 := mi.HashInfoBytes().HexString()
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=%s&x.pe=%s", v1, url.QueryEscape(name), addr)
	return &m44SeederFixture{
		name: name, payloads: map[string][]byte{name: payload},
		v1Hex: v1, canonical: v1, magnet: magnet,
		metainfoRaw: raw, metainfo: mi,
		seederClient: cl, seederTor: tor, seederAddr: addr,
	}
}

func startM44HybridSeeder(t *testing.T, ctx context.Context, name string, payload []byte) *m44SeederFixture {
	t.Helper()
	albumDir := filepath.Join(t.TempDir(), "seeder-hybrid", name)
	if err := os.MkdirAll(albumDir, 0o750); err != nil {
		t.Fatalf("mkdir seeder hybrid: %v", err)
	}
	trackName := "track.flac"
	if err := os.WriteFile(filepath.Join(albumDir, trackName), payload, 0o640); err != nil {
		t.Fatalf("write seeder hybrid payload: %v", err)
	}
	id, err := ppcrypto.GenerateIdentity("m44-hybrid-seeder", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity hybrid: %v", err)
	}
	res, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       albumDir,
		Title:           name,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		GenerateHybrid:  true,
		PieceLength:     16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath hybrid: %v", err)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(res.MetaInfo)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr hybrid: %v", err)
	}
	spec.Storage = newDownloadStorage(albumDir)
	cl := newM44LocalBTClient(t, albumDir)
	t.Cleanup(func() { cl.Close() })
	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder add hybrid: %v", err)
	}
	<-tor.GotInfo()
	if err := tor.VerifyDataContext(ctx); err != nil {
		t.Fatalf("seeder verify hybrid: %v", err)
	}
	addr := localBTListenAddr(t, cl)
	v1 := res.InfoHashV1.HexString()
	v2 := res.InfoHashV2.HexString()
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=%s&x.pe=%s", v1, url.QueryEscape(name), addr)
	return &m44SeederFixture{
		name: name, payloads: map[string][]byte{trackName: payload},
		v1Hex: v1, v2Hex: v2, canonical: v2, magnet: magnet,
		metainfoRaw: res.MetaInfoBytes, metainfo: res.MetaInfo,
		seederClient: cl, seederTor: tor, seederAddr: addr,
	}
}

func encodeMetaInfo(mi *metainfo.MetaInfo) ([]byte, error) {
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func waitM44Condition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	if timeout < 10*time.Second {
		timeout = 10 * time.Second
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func (f *m44DataFixture) enablePromotion() {
	f.t.Helper()
	if err := f.node.swarm.EnableFillPromotion(testFillPromotionPolicy(), f.lib); err != nil {
		f.t.Fatalf("EnableFillPromotion: %v", err)
	}
	f.lib.SetSeedActivityProvider(f.node.swarm.LibrarySeedActive)
}

func (f *m44DataFixture) downloadAndPromoteExternal(t *testing.T, seeder *m44SeederFixture, hint library.ProvenanceHint) (*library.Item, library.SeedLink) {
	t.Helper()
	req := ExternalTorrentRequest{MagnetURI: seeder.magnet, Provenance: hint}
	opened, err := f.node.swarm.OpenExternalPublicStream(f.ctx, req, 0)
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	reader, _, err := f.node.swarm.OpenExternalStreamReader(f.ctx, opened.InfoHash, 0)
	if err != nil {
		t.Fatalf("OpenExternalStreamReader: %v", err)
	}
	got, rerr := io.ReadAll(reader)
	_ = reader.Close()
	if rerr != nil {
		t.Fatalf("read external payload: %v", rerr)
	}
	want := seeder.payloads["track.flac"]
	if want == nil {
		want = seeder.payloads[seeder.name]
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("external payload mismatch: got %d want %d", len(got), len(want))
	}
	var item *library.Item
	waitM44Condition(t, 30*time.Second, "fill promoted into library", func() bool {
		pins, _, err := f.lib.ListPins(f.ctx, library.PinAutoCache, "", 20)
		if err != nil || len(pins) == 0 || pins[0].Item == nil {
			return false
		}
		item = pins[0].Item
		return true
	})
	var link library.SeedLink
	waitM44Condition(t, 20*time.Second, "library seed link recorded", func() bool {
		links, err := f.lib.ListActiveSeedLinks(f.ctx)
		if err != nil || len(links) == 0 {
			return false
		}
		for _, l := range links {
			if l.ContentID == item.ContentID {
				link = l
				return true
			}
		}
		return false
	})
	return item, link
}

func (f *m44DataFixture) mountedSeed(hash string) *librarySeedMount {
	f.node.swarm.librarySeedMu.Lock()
	defer f.node.swarm.librarySeedMu.Unlock()
	return f.node.swarm.librarySeedMounts[hash]
}

func TestM44ExternalV1AndV2LibrarySeedLinksSurviveRestartAndCacheClean(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T, ctx context.Context, name string, payload []byte) *m44SeederFixture
	}{
		{name: "v1", build: startM44V1Seeder},
		{name: "hybrid-v2", build: startM44HybridSeeder},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			f := newM44DataFixture(t, "m44-"+tc.name)
			defer f.stop()

			payload := m44Payload(96*1024 + 137)
			trackName := tc.name + "-track.flac"
			seeder := tc.build(t, ctx, trackName, payload)
			if tc.name == "hybrid-v2" {
				seeder.payloads["track.flac"] = payload
				seeder.name = "track.flac"
			}
			f.enablePromotion()
			hint := library.ProvenanceHint{
				ProviderKind: "torznab", ProviderName: "M44 Indexer " + tc.name,
				Delivery: "swarm", ReleaseTitle: "M44 Release " + tc.name,
			}
			item, link := f.downloadAndPromoteExternal(t, seeder, hint)
			if link.InfoHash != seeder.canonical {
				t.Fatalf("seed link info_hash = %q, want %q", link.InfoHash, seeder.canonical)
			}
			if link.TorrentRelPath != trackName && link.TorrentRelPath != "track.flac" {
				t.Fatalf("seed link torrent path = %q", link.TorrentRelPath)
			}
			prov, ok, err := f.lib.GetProvenance(ctx, item.ContentID)
			if err != nil || !ok || prov.ProviderName != "M44 Indexer "+tc.name || prov.Delivery != "swarm" {
				t.Fatalf("promoted provenance = %+v ok=%t err=%v", prov, ok, err)
			}

			// The verified metainfo is retained in the durable manifests directory.
			metaPath := filepath.Join(f.node.swarm.manifestsDir, link.InfoHash+".torrent")
			if _, err := os.Stat(metaPath); err != nil {
				t.Fatalf("durable verified metainfo missing at %s: %v", metaPath, err)
			}

			// CleanStreamCache evicts the ephemeral stream-cache swarm; reconcile then
			// mounts the zero-copy library-backed seeder from the canonical file.
			if _, _, err := f.node.swarm.CleanStreamCache(ctx, 0, 1); err != nil {
				t.Fatalf("CleanStreamCache: %v", err)
			}
			waitM44Condition(t, 15*time.Second, "stream cache eviction", func() bool {
				entries, rerr := os.ReadDir(filepath.Join(f.node.swarm.streamCacheDir, "external", seeder.v1Hex))
				if rerr == nil {
					return len(entries) == 0
				}
				return os.IsNotExist(rerr)
			})
			if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
				t.Fatalf("ReconcileLibraryExternalSeeds: %v", err)
			}
			m := f.mountedSeed(link.InfoHash)
			if m == nil {
				t.Fatalf("library seed mount missing for %s", link.InfoHash)
			}
			if !f.node.swarm.LibrarySeedActive(link.InfoHash) {
				t.Fatal("library seed mount not active")
			}
			if f.node.swarm.PublicNoUpload() {
				t.Fatal("public reciprocity invariant violated")
			}
			waitM44Condition(t, 15*time.Second, "mounted torrent verified", func() bool {
				if m.torrent == nil || m.torrent.Info() == nil {
					return false
				}
				if m.torrent.BytesCompleted() != m.torrent.Length() {
					return false
				}
				for _, pi := range m.storage.heldPieces() {
					if !m.torrent.PieceState(pi).Complete {
						return false
					}
				}
				return true
			})
			abs, err := f.lib.AbsPath(item)
			if err != nil {
				t.Fatalf("library abs path: %v", err)
			}
			if _, err := os.Stat(abs); err != nil {
				t.Fatalf("canonical library file missing after cache clean: %v", err)
			}
			assertNoExternalStreamCacheCopy(t, f.node.swarm.streamCacheDir, seeder.v1Hex, link.InfoHash)

			// A second CleanStreamCache pass leaves the library-backed mount untouched.
			if _, _, err := f.node.swarm.CleanStreamCache(ctx, 0, 1); err != nil {
				t.Fatalf("second CleanStreamCache: %v", err)
			}
			if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
				t.Fatalf("reconcile after second cache clean: %v", err)
			}
			if f.mountedSeed(link.InfoHash) == nil {
				t.Fatal("library seed mount lost after second CleanStreamCache")
			}
			assertNoExternalStreamCacheCopy(t, f.node.swarm.streamCacheDir, seeder.v1Hex, link.InfoHash)

			// Full restart: stop the node/engine, reopen the same data dir and DB,
			// reconcile, and verify the library-backed seeder is restored.
			f.restart("m44-" + tc.name + "-restart")
			if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
				t.Fatalf("reconcile after restart: %v", err)
			}
			m = f.mountedSeed(link.InfoHash)
			if m == nil {
				t.Fatal("library seed mount missing after full restart")
			}
			if !f.node.swarm.LibrarySeedActive(link.InfoHash) {
				t.Fatal("library seed mount not active after restart")
			}
			waitM44Condition(t, 15*time.Second, "restarted torrent bits verified", func() bool {
				if m.torrent == nil || m.torrent.Info() == nil {
					return false
				}
				return m.torrent.BytesCompleted() == m.torrent.Length()
			})
			assertNoExternalStreamCacheCopy(t, f.node.swarm.streamCacheDir, seeder.v1Hex, link.InfoHash)

			// Unpin + GC (DeleteContentIfUnreferenced) cascades the seed link and
			// Reconcile drops the public seeder cleanly.
			pins, _, err := f.lib.ListPins(ctx, "", "", 50)
			if err != nil {
				t.Fatalf("list pins: %v", err)
			}
			var pinIDs []string
			for _, p := range pins {
				if p.ContentID == item.ContentID {
					pinIDs = append(pinIDs, p.PinID)
				}
			}
			if _, err := f.lib.Unpin(ctx, pinIDs); err != nil {
				t.Fatalf("unpin: %v", err)
			}
			deleted, err := f.lib.DeleteContentIfUnreferenced(ctx, item.ContentID)
			if err != nil || !deleted {
				t.Fatalf("DeleteContentIfUnreferenced = %t err=%v", deleted, err)
			}
			linksAfter, err := f.lib.ListActiveSeedLinks(ctx)
			if err != nil {
				t.Fatalf("ListActiveSeedLinks after delete: %v", err)
			}
			if len(linksAfter) != 0 {
				t.Fatalf("seed links survived cascade: %+v", linksAfter)
			}
			if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
				t.Fatalf("reconcile after unpin/gc: %v", err)
			}
			if f.mountedSeed(link.InfoHash) != nil || f.node.swarm.LibrarySeedMountCount() != 0 {
				t.Fatalf("seeder not dropped after unpin/gc: mounts=%d", f.node.swarm.LibrarySeedMountCount())
			}
			if f.node.swarm.PublicTorrentCount() != 0 {
				t.Fatalf("publicClient still holds %d torrents after unpin/gc", f.node.swarm.PublicTorrentCount())
			}
			if _, err := os.Stat(abs); !os.IsNotExist(err) {
				t.Fatalf("canonical file survived unpin/gc: %v", err)
			}
		})
	}
}

func assertNoExternalStreamCacheCopy(t *testing.T, streamCacheDir, v1Hex, canonical string) {
	t.Helper()
	for _, key := range []string{v1Hex, canonical} {
		if key == "" {
			continue
		}
		root := filepath.Join(streamCacheDir, "external", key)
		var count int
		_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			count++
			return nil
		})
		if count != 0 {
			t.Fatalf("zero-copy library seeding duplicated %d files into stream_cache/external/%s", count, key)
		}
	}
}

func (f *m44DataFixture) promotePayload(t *testing.T, name string, payload []byte, origin library.Origin) *library.Item {
	t.Helper()
	stage, err := f.lib.StageReserve(f.ctx, library.StageHint{
		TransferID: "m44-promote-" + name, Name: name, MIME: "audio/flac", SizeBytes: int64(len(payload)),
	})
	if err != nil {
		t.Fatalf("StageReserve: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stage.Dir, name), payload, 0o640); err != nil {
		t.Fatalf("write staged: %v", err)
	}
	it, err := f.lib.Promote(f.ctx, stage.TransferID, library.TrackMeta{
		Artist: "M44 Artist", AlbumArtist: "M44 Artist", Album: "M44 Album", Title: "M44 Track",
		MIME: "audio/flac", TrackNo: 1, Year: 2024,
	}, library.Source{Kind: origin, TorrentName: "M44 Album", RelPath: name})
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	return it
}

func writeM44Manifest(t *testing.T, manifestsDir, hash string, raw []byte) {
	t.Helper()
	if err := os.MkdirAll(manifestsDir, 0o750); err != nil {
		t.Fatalf("mkdir manifests: %v", err)
	}
	if err := os.WriteFile(filepath.Join(manifestsDir, hash+".torrent"), raw, 0o600); err != nil {
		t.Fatalf("write manifest metainfo: %v", err)
	}
}

type m44FakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *m44FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *m44FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestM44PersistedSeedCountersAndGoalEnforcement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	f := newM44DataFixture(t, "m44-counters")
	defer f.stop()

	payload := m44Payload(128*1024 + 71)
	trackName := "counter-track.flac"
	seeder := startM44V1Seeder(t, ctx, trackName, payload)
	item := f.promotePayload(t, trackName, payload, library.OriginExternal)
	writeM44Manifest(t, f.node.swarm.manifestsDir, seeder.v1Hex, seeder.metainfoRaw)

	linkHash := seeder.v1Hex
	if err := f.lib.UpsertSeedLink(ctx, library.SeedLink{
		ContentID: item.ContentID, InfoHash: linkHash, FileIndex: 0,
		TorrentRelPath: trackName, FileSize: int64(len(payload)),
		Origin: "external", Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertSeedLink: %v", err)
	}
	f.node.swarm.SetLibraryResolver(f.lib)
	f.lib.SetSeedActivityProvider(f.node.swarm.LibrarySeedActive)

	clock := &m44FakeClock{now: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)}
	f.node.swarm.clock = clock.Now
	f.node.swarm.SetLibrarySeedFlushInterval(5 * time.Second)

	if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
		t.Fatalf("ReconcileLibraryExternalSeeds: %v", err)
	}
	m := f.mountedSeed(linkHash)
	if m == nil {
		t.Fatal("library seed mount missing")
	}
	if m.paused || !f.node.swarm.LibrarySeedActive(linkHash) {
		t.Fatal("fresh mount unexpectedly paused")
	}

	// Seed a real peer from the zero-copy library-backed seeder so publicClient
	// accrues genuine reciprocal upload bytes.
	leechDir := filepath.Join(t.TempDir(), "leecher")
	if err := os.MkdirAll(leechDir, 0o750); err != nil {
		t.Fatalf("mkdir leecher: %v", err)
	}
	leecher := newM44LocalBTClient(t, leechDir)
	defer leecher.Close()
	leechCfgSpec, err := torrent.TorrentSpecFromMetaInfoErr(seeder.metainfo)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr leecher: %v", err)
	}
	leechCfgSpec.Storage = torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   leechDir,
		PieceCompletion: torrentstorage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		TorrentDirMaker: func(dir string, _ *metainfo.Info, _ metainfo.Hash) string { return dir },
		FilePathMaker: func(opts torrentstorage.FilePathMakerOpts) string {
			if parts := opts.File.BestPath(); len(parts) > 0 {
				return filepath.Join(parts...)
			}
			return opts.Info.BestName()
		},
	})
	leechTor, _, err := leecher.AddTorrentSpec(leechCfgSpec)
	if err != nil {
		t.Fatalf("leecher AddTorrentSpec: %v", err)
	}
	<-leechTor.GotInfo()
	leechTor.DownloadAll()
	addrs := []string{f.node.swarm.PublicListenAddr()}
	if len(addrs) == 0 || addrs[0] == "" {
		t.Fatal("node has no public BT listen addr")
	}
	peers := make([]torrent.PeerInfo, 0, 1)
	for _, addr := range addrs {
		peers = append(peers, torrent.PeerInfo{Addr: torrent.StringAddr(addr), Source: torrent.PeerSourceDirect, Trusted: true})
	}
	leechTor.AddPeers(peers)
	waitM44Condition(t, 30*time.Second, "leecher completes from library seeder", func() bool {
		return leechTor.BytesCompleted() == leechTor.Length()
	})
	waitM44Condition(t, 15*time.Second, "seeder accrues upload bytes", func() bool {
		return torrentUploadedBytes(m.torrent) > 0
	})

	// Advance the injected clock past 5 seconds and flush session counters.
	clock.Advance(6 * time.Second)
	f.node.swarm.evaluateSeedGoals()
	if err := f.node.swarm.FlushLibrarySeedCounters(ctx); err != nil {
		t.Fatalf("FlushLibrarySeedCounters: %v", err)
	}
	links, err := f.lib.ListActiveSeedLinks(ctx)
	if err != nil || len(links) != 1 {
		t.Fatalf("active seed links = %+v err=%v", links, err)
	}
	persistedUpload := links[0].UploadedBytes
	persistedSeconds := links[0].SeedSeconds
	if persistedUpload <= 0 {
		t.Fatalf("uploaded_bytes not flushed: %d", persistedUpload)
	}
	if persistedSeconds < 6 {
		t.Fatalf("seed_seconds not flushed: %d", persistedSeconds)
	}

	// Restart with persisted counters and time goal: startup evaluation must pause
	// immediately based on persisted_seed_seconds.
	f.restart("m44-counters-restart")
	f.node.swarm.SetLibrarySeedFlushInterval(5 * time.Second)
	if err := f.node.swarm.SetSeedGoalPolicy(SeedGoalPolicy{
		Enabled: true, Mode: SeedGoalTime, TimeSeconds: 5,
	}); err != nil {
		t.Fatalf("SetSeedGoalPolicy time: %v", err)
	}
	if err := f.node.swarm.ReconcileLibraryExternalSeeds(ctx); err != nil {
		t.Fatalf("reconcile after restart: %v", err)
	}
	m = f.mountedSeed(linkHash)
	if m == nil {
		t.Fatal("library seed mount missing after restart")
	}
	if !m.paused || m.pauseReason != "time_goal" {
		t.Fatalf("restored time goal did not pause mount: paused=%t reason=%q", m.paused, m.pauseReason)
	}
	if f.node.swarm.LibrarySeedActive(linkHash) {
		t.Fatal("goal-paused mount still reports seeding active")
	}
	links, err = f.lib.ListActiveSeedLinks(ctx)
	if err != nil || len(links) != 1 {
		t.Fatalf("seed links after restart = %+v err=%v", links, err)
	}
	if links[0].UploadedBytes != persistedUpload || links[0].SeedSeconds < persistedSeconds {
		t.Fatalf("persisted counters changed across restart: got %+v want uploaded=%d seconds>=%d",
			links[0], persistedUpload, persistedSeconds)
	}

	// Disabling the goal resumes; a persisted-upload ratio goal pauses again.
	if err := f.node.swarm.SetSeedGoalPolicy(SeedGoalPolicy{}); err != nil {
		t.Fatalf("disable goal: %v", err)
	}
	if m.paused || !f.node.swarm.LibrarySeedActive(linkHash) {
		t.Fatal("disabling goal did not resume library seeder")
	}
	if err := f.node.swarm.SetSeedGoalPolicy(SeedGoalPolicy{
		Enabled: true, Mode: SeedGoalRatio, Ratio: 0.1,
	}); err != nil {
		t.Fatalf("set ratio goal: %v", err)
	}
	if !m.paused || m.pauseReason != "ratio_goal" {
		t.Fatalf("persisted upload ratio goal did not pause: paused=%t reason=%q", m.paused, m.pauseReason)
	}
}
