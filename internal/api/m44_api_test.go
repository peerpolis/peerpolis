package api_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

type m44APINode struct {
	paths  config.Paths
	swarm  *data.SwarmEngine
	lib    *library.Service
	client pbv1.DaemonServiceClient
	stop   func()
}

func startM44APINode(t *testing.T, name string) *m44APINode {
	t.Helper()
	ctx := context.Background()
	baseDir := filepath.Join(t.TempDir(), name)
	paths, err := config.ResolvePaths(baseDir)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	repo := storage.NewRepository(db)
	h, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	gm, err := control.NewGroupManager(ctx, h, repo, control.GroupManagerConfig{AutoEnsureSelfGroup: false})
	if err != nil {
		t.Fatalf("NewGroupManager: %v", err)
	}
	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{DirectListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewAuthTransport: %v", err)
	}
	libStore, err := library.NewStore(db)
	if err != nil {
		t.Fatalf("library.NewStore: %v", err)
	}
	libSvc, err := library.New(paths.LibraryDir, libStore, library.Options{
		StoreUUID:      "m44-api-test-store",
		UserID:         "user-m44",
		ProtectedPaths: []string{paths.GroupPoolDir, paths.StreamCacheDir, paths.ManifestsDir},
		PoolDir:        paths.GroupPoolDir,
		Clock:          time.Now,
		StagingTTL:     time.Hour,
		Logger:         slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("library.New: %v", err)
	}
	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:                  id,
		ManifestsDir:              paths.ManifestsDir,
		StreamCacheDir:            paths.StreamCacheDir,
		Auth:                      auth,
		Groups:                    &m5GroupCtxAdapter{gm: gm},
		StreamCatalog:             api.NewStreamCatalogAdapter(repo, gm),
		PublicListenAddr:          "127.0.0.1:0",
		EnablePublicDHT:           false,
		EnablePublicTrackers:      false,
		EnablePublicPEX:           false,
		DisablePublicUTP:          true,
		DisablePublicIPv6:         true,
		AllowLoopbackDebridHTTP:   true,
		TransferTelemetryInterval: 25 * time.Millisecond,
		Library:                   libSvc,
		FillPromotionSink:         libSvc,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}
	libSvc.SetSeedActivityProvider(engine.LibrarySeedActive)

	httpStreamSrv, err := api.NewHTTPStreamServer(engine, api.HTTPStreamConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("NewHTTPStreamServer: %v", err)
	}
	sockPath := filepath.Join(t.TempDir(), name+".sock")
	grpcSrv, err := api.NewGRPCServer("unix://"+sockPath, h, gm)
	if err != nil {
		t.Fatalf("NewGRPCServer: %v", err)
	}
	grpcSrv.AttachDataPlane(repo, engine, nil)
	grpcSrv.SetHTTPStreamBaseURL(httpStreamSrv.BaseURL())
	grpcSrv.SetPrivateBTAddr(auth.DirectAddr())
	grpcSrv.AttachLibrary(libSvc, paths.ConfigPath)

	srvCtx, srvCancel := context.WithCancel(context.Background())
	var srvWG sync.WaitGroup
	srvWG.Add(3)
	go func() {
		defer srvWG.Done()
		_ = grpcSrv.Serve(srvCtx)
	}()
	go func() {
		defer srvWG.Done()
		_ = httpStreamSrv.Serve(srvCtx)
	}()
	go func() {
		defer srvWG.Done()
		_ = engine.RunTransferTelemetry(srvCtx)
	}()
	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			_ = conn.Close()
			srvCancel()
			srvWG.Wait()
			_ = engine.Close()
			_ = gm.Close()
			_ = h.Close()
			_ = db.Close(context.Background())
		})
	}
	t.Cleanup(stop)
	return &m44APINode{paths: paths, swarm: engine, lib: libSvc,
		client: pbv1.NewDaemonServiceClient(conn), stop: stop}
}

func startM44APIV1Seeder(t *testing.T, ctx context.Context, name string, payload []byte) (string, string) {
	t.Helper()
	seederDir := filepath.Join(t.TempDir(), "apiseeder")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("mkdir api seeder: %v", err)
	}
	filePath := filepath.Join(seederDir, name)
	if err := os.WriteFile(filePath, payload, 0o640); err != nil {
		t.Fatalf("write api seeder: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(filePath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	spec.Storage = torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   seederDir,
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
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = seederDir
	cfg.DefaultStorage = newAPISeederStorage(seederDir)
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
		t.Fatalf("seeder NewClient: %v", err)
	}
	t.Cleanup(func() { cl.Close() })
	tor, _, err := cl.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder AddTorrentSpec: %v", err)
	}
	<-tor.GotInfo()
	if err := tor.VerifyDataContext(ctx); err != nil {
		t.Fatalf("seeder VerifyDataContext: %v", err)
	}
	var addr string
	for _, a := range cl.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			addr = tcp.String()
			break
		}
	}
	v1 := mi.HashInfoBytes().HexString()
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=%s&x.pe=%s", v1, url.QueryEscape(name), addr)
	return v1, magnet
}

func newAPISeederStorage(baseDir string) torrentstorage.ClientImplCloser {
	return torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   baseDir,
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
}

func TestM44PinLibraryItemsAcceptsExternalV1Hash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	payload := make([]byte, 64*1024+13)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	copy(payload[:4], "fLaC")
	name := "api-v1-track.flac"
	v1Hex, magnet := startM44APIV1Seeder(t, ctx, name, payload)
	if _, err := hex.DecodeString(v1Hex); err != nil || len(v1Hex) != 40 {
		t.Fatalf("invalid v1 hash: %q", v1Hex)
	}
	node := startM44APINode(t, "m44-api")

	openResp, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		MagnetUri: magnet,
		FileIndex: 0,
		Provenance: &pbv1.LibraryProvenanceHint{
			ProviderKind: "Torznab",
			ProviderName: "M44 API Indexer https://tracker.invalid/announce?passkey=SECRET",
			Delivery:     "swarm",
			ReleaseTitle: "API Release /home/alice/private.flac",
		},
	})
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	reader, _, err := node.swarm.OpenExternalStreamReader(ctx, openResp.GetInfoHash(), 0)
	if err != nil {
		t.Fatalf("OpenExternalStreamReader: %v", err)
	}
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("external payload mismatch: err=%v len=%d", err, len(got))
	}
	// Auto-promotion is disabled in this fixture; the PinLibraryItems RPC must
	// promote the completed external v1 file on demand via the M43 path.
	pinned, err := node.client.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{InfoHash: v1Hex, FileIndex: 0}},
		PinKind: "deliberate",
	})
	if err != nil {
		t.Fatalf("PinLibraryItems v1: %v", err)
	}
	if len(pinned.GetResults()) != 1 {
		t.Fatalf("pin results = %d, want 1", len(pinned.GetResults()))
	}
	res := pinned.GetResults()[0]
	if !res.GetOk() || res.GetPinId() == "" || res.GetItem() == nil || res.GetAbsPath() == "" {
		t.Fatalf("pin v1 result = %+v", res)
	}
	if res.GetAction() != "downloaded" && res.GetAction() != "existing" {
		t.Fatalf("pin v1 action = %q", res.GetAction())
	}
	item := res.GetItem()
	if item.GetContentId() == "" || item.GetState() != "present" {
		t.Fatalf("pinned item = %+v", item)
	}
	if _, err := os.Stat(res.GetAbsPath()); err != nil {
		t.Fatalf("pinned abs_path missing: %v", err)
	}
	prov := item.GetProvenance()
	if prov == nil || prov.GetProviderKind() != "torznab" || prov.GetDelivery() != "swarm" {
		t.Fatalf("pinned item provenance = %+v", prov)
	}
	if !strings.HasPrefix(prov.GetProviderName(), "M44 API Indexer") ||
		strings.Contains(strings.ToLower(prov.GetProviderName()+prov.GetReleaseTitle()), "https://") ||
		strings.Contains(strings.ToLower(prov.GetProviderName()+prov.GetReleaseTitle()), "passkey=") ||
		strings.Contains(strings.ToLower(prov.GetProviderName()+prov.GetReleaseTitle()), "/home/") {
		t.Fatalf("provenance leaked unsanitized data: %+v", prov)
	}
	if item.GetSeedLinksCount() != 1 {
		t.Fatalf("seed_links_count = %d, want 1", item.GetSeedLinksCount())
	}

	// A second pin resolves the durable library_seed_links row by the 40-char
	// v1 info_hash + file_index immediately.
	pinnedAgain, err := node.client.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{InfoHash: strings.ToUpper(v1Hex), FileIndex: 0}},
		PinKind: "deliberate",
	})
	if err != nil {
		t.Fatalf("PinLibraryItems second: %v", err)
	}
	if len(pinnedAgain.GetResults()) != 1 || !pinnedAgain.GetResults()[0].GetOk() ||
		pinnedAgain.GetResults()[0].GetAction() != "existing" ||
		pinnedAgain.GetResults()[0].GetItem().GetContentId() != item.GetContentId() {
		t.Fatalf("second pin result = %+v", pinnedAgain.GetResults())
	}

	stats, err := node.client.GetLibrarySourceStats(ctx, &pbv1.GetLibrarySourceStatsRequest{})
	if err != nil {
		t.Fatalf("GetLibrarySourceStats: %v", err)
	}
	if stats.GetTotalTracks() != 1 || stats.GetKnownProvenanceTracks() != 1 ||
		stats.GetUnknownProvenanceTracks() != 0 || stats.GetTotalBytes() != uint64(len(payload)) {
		t.Fatalf("source stats summary = %+v", stats)
	}
	if len(stats.GetSources()) != 1 {
		t.Fatalf("source stats entries = %+v", stats.GetSources())
	}
	src := stats.GetSources()[0]
	if src.GetProviderKind() != "torznab" || src.GetProviderName() != "M44 API Indexer" ||
		src.GetDelivery() != "swarm" || src.GetTrackCount() != 1 ||
		src.GetTotalBytes() != uint64(len(payload)) {
		t.Fatalf("source stats entry = %+v", src)
	}
	// Unknown/nonexistent v1 hash still reports NotFound.
	_, err = node.client.PinLibraryItems(ctx, &pbv1.PinLibraryItemsRequest{
		Keys:    []*pbv1.LibraryKey{{InfoHash: strings.Repeat("ab", 20), FileIndex: 0}},
		PinKind: "deliberate",
	})
	requireCode(t, err, codes.NotFound)
}
