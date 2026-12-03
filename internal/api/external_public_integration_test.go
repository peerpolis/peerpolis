package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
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
	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type externalTestNode struct {
	paths      config.Paths
	repo       *storage.Repository
	swarm      *data.SwarmEngine
	httpStream *api.HTTPStreamServer
	client     pbv1.DaemonServiceClient
	stop       func()
}

func startExternalTestNode(t *testing.T, name string, enablePublicTrackers bool) *externalTestNode {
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
	engine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:                  id,
		ManifestsDir:              paths.ManifestsDir,
		StreamCacheDir:            paths.StreamCacheDir,
		Auth:                      auth,
		Groups:                    &m5GroupCtxAdapter{gm: gm},
		StreamCatalog:             api.NewStreamCatalogAdapter(repo, gm),
		PublicListenAddr:          "127.0.0.1:0",
		EnablePublicDHT:           false,
		EnablePublicTrackers:      enablePublicTrackers,
		EnablePublicPEX:           false,
		DisablePublicUTP:          true,
		DisablePublicIPv6:         true,
		AllowLoopbackDebridHTTP:   true,
		TransferTelemetryInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSwarmEngine: %v", err)
	}

	httpStreamSrv, err := api.NewHTTPStreamServer(engine, api.HTTPStreamConfig{
		ListenAddr: "127.0.0.1:0",
	})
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

	srvCtx, srvCancel := context.WithCancel(context.Background())
	var srvWG sync.WaitGroup
	srvWG.Add(2)
	go func() {
		defer srvWG.Done()
		_ = grpcSrv.Serve(srvCtx)
	}()
	go func() {
		defer srvWG.Done()
		_ = httpStreamSrv.Serve(srvCtx)
	}()
	go func() {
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

	return &externalTestNode{
		paths:      paths,
		repo:       repo,
		swarm:      engine,
		httpStream: httpStreamSrv,
		client:     pbv1.NewDaemonServiceClient(conn),
		stop:       stop,
	}
}

type albumTrackFixture struct {
	name   string
	data   []byte
	sha256 [32]byte
}

func buildMultiFileAlbumFixture(t *testing.T, albumDir string) []albumTrackFixture {
	t.Helper()
	if err := os.MkdirAll(albumDir, 0o750); err != nil {
		t.Fatalf("MkdirAll albumDir: %v", err)
	}

	specs := []struct {
		name string
		size int
		flac bool
	}{
		{name: "01-intro.flac", size: 700 * 1024, flac: true},
		{name: "02-solo.flac", size: 2400 * 1024, flac: true}, // > Head(512K) + Tail(128K), spans 38 pieces at 64 KiB
		{name: "03-outro.mp3", size: 450 * 1024, flac: false},
	}

	fixtures := make([]albumTrackFixture, 0, len(specs))
	for i, sp := range specs {
		dst := filepath.Join(albumDir, sp.name)
		var raw []byte
		var sum [32]byte
		if sp.flac {
			raw, sum = buildSyntheticFLACFixture(t, dst, sp.size)
		} else {
			raw = make([]byte, sp.size)
			copy(raw, []byte("ID3\x03\x00\x00\x00\x00\x00\x00"))
			for j := 10; j < len(raw); j++ {
				raw[j] = byte((j*29 + i*7 + 13) & 0xFF)
			}
			if err := os.WriteFile(dst, raw, 0o640); err != nil {
				t.Fatalf("WriteFile %s: %v", dst, err)
			}
			sum = sha256.Sum256(raw)
		}
		fixtures = append(fixtures, albumTrackFixture{
			name:   sp.name,
			data:   raw,
			sha256: sum,
		})
	}
	return fixtures
}

func newPlainLocalBTClient(t *testing.T, dataDir string) (*torrent.Client, string) {
	t.Helper()
	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dataDir
	cfg.DefaultStorage = torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   dataDir,
		PieceCompletion: torrentstorage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
	})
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
		t.Fatalf("plain BT NewClient: %v", err)
	}
	var listenAddr string
	for _, a := range cl.ListenAddrs() {
		if tcp, ok := a.(*net.TCPAddr); ok {
			listenAddr = tcp.String()
			break
		}
	}
	if listenAddr == "" {
		cl.Close()
		t.Fatal("plain BT client did not expose TCP listen addr")
	}
	return cl, listenAddr
}

func verifyHTTPStreamRangeAndBody(t *testing.T, streamURL, wantMime string, expected []byte, expectedSHA256 [32]byte) {
	t.Helper()
	httpClient := &http.Client{Timeout: 15 * time.Second}

	// 1. HEAD
	headReq, _ := http.NewRequest(http.MethodHead, streamURL, nil)
	headResp, err := httpClient.Do(headReq)
	if err != nil {
		t.Fatalf("HEAD %s: %v", streamURL, err)
	}
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD status=%d, want 200", headResp.StatusCode)
	}
	if headResp.Header.Get("Content-Type") != wantMime {
		t.Fatalf("HEAD Content-Type=%q, want %q", headResp.Header.Get("Content-Type"), wantMime)
	}
	if headResp.Header.Get("Accept-Ranges") != "bytes" {
		t.Fatalf("HEAD Accept-Ranges=%q, want bytes", headResp.Header.Get("Accept-Ranges"))
	}
	if headResp.ContentLength != int64(len(expected)) {
		t.Fatalf("HEAD Content-Length=%d, want %d", headResp.ContentLength, len(expected))
	}

	// 2. 206 Partial Content: head, middle, and tail byte ranges.
	ranges := [][2]int{
		{0, 16383},
		{1024 * 1024, 1024*1024 + 65535},
		{len(expected) - 16384, len(expected) - 1},
	}
	for _, rg := range ranges {
		req, _ := http.NewRequest(http.MethodGet, streamURL, nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", rg[0], rg[1]))
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("GET range %v: %v", rg, err)
		}
		got, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil {
			t.Fatalf("read range %v: %v", rg, rerr)
		}
		if resp.StatusCode != http.StatusPartialContent {
			t.Fatalf("range %v status=%d, want 206", rg, resp.StatusCode)
		}
		if !bytes.Equal(got, expected[rg[0]:rg[1]+1]) {
			t.Fatalf("range %v bytes mismatch (got %d bytes)", rg, len(got))
		}
	}

	// 3. 416 Range Not Satisfiable.
	oobReq, _ := http.NewRequest(http.MethodGet, streamURL, nil)
	oobReq.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", len(expected)+100, len(expected)+200))
	oobResp, err := httpClient.Do(oobReq)
	if err != nil {
		t.Fatalf("GET 416: %v", err)
	}
	_ = oobResp.Body.Close()
	if oobResp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("OOB range status=%d, want 416", oobResp.StatusCode)
	}

	// 4. Full GET (200 OK) with SHA-256 verification.
	fullResp, err := httpClient.Get(streamURL)
	if err != nil {
		t.Fatalf("GET full %s: %v", streamURL, err)
	}
	fullBody, err := io.ReadAll(fullResp.Body)
	_ = fullResp.Body.Close()
	if err != nil {
		t.Fatalf("read full body: %v", err)
	}
	if fullResp.StatusCode != http.StatusOK {
		t.Fatalf("GET full status=%d, want 200", fullResp.StatusCode)
	}
	if gotHash := sha256.Sum256(fullBody); gotHash != expectedSHA256 {
		t.Fatalf("full GET SHA-256 mismatch: got %x want %x (len=%d want=%d)",
			gotHash, expectedSHA256, len(fullBody), len(expected))
	}
}

// Hermetic offline test (v1 multi-file album):
//   - Plain local anacrolix/torrent seeder serving a 3-track album fixture.
//   - Verifies InspectExternalTorrent resolves exact files via BEP 9 without downloading payload pieces.
//   - Verifies OpenExternalPublicStream streams track 2 over /stream/external/{info_hash_hex}/{file_index}
//     (HEAD, 200 OK, 206 head/mid/tail, 416, SHA-256 match) using ephemeral storage/stream_cache/external/.
//   - Verifies zero privateClient registration, zero SQLite catalog entries, PublicNoUpload()==false,
//     AND behavioral public reciprocity (a second plain BT client downloads the cached track from
//     peerpolisd's publicClient after the original seeder shuts down).
func TestExternalPublicRPCs_V1MultiFileInspectStreamAndReciprocity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	seederRoot := filepath.Join(t.TempDir(), "seeder-root")
	albumDir := filepath.Join(seederRoot, "test-jazz-album")
	tracks := buildMultiFileAlbumFixture(t, albumDir)

	// Build a pure BitTorrent v1 multi-file metainfo.
	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(albumDir); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode.Marshal: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	seeder, seederAddr := newPlainLocalBTClient(t, seederRoot)
	seederClosed := false
	closeSeeder := func() {
		if !seederClosed {
			seederClosed = true
			seeder.Close()
		}
	}
	defer closeSeeder()

	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr: %v", err)
	}
	seederTor, _, err := seeder.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder AddTorrentSpec: %v", err)
	}
	<-seederTor.GotInfo()
	seederTor.VerifyDataContext(ctx)
	if seederTor.BytesMissing() != 0 {
		t.Fatalf("seeder missing %d bytes after VerifyData", seederTor.BytesMissing())
	}

	magnetURI := fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=test-jazz-album&x.pe=%s", v1Hex, seederAddr)

	node := startExternalTestNode(t, "ext-v1-node", false)

	// 1. InspectExternalTorrent: exact multi-file list with ZERO payload pieces downloaded.
	inspectResp, err := node.client.InspectExternalTorrent(ctx, &pbv1.InspectExternalTorrentRequest{
		MagnetUri: magnetURI,
		TimeoutMs: 10000,
	})
	if err != nil {
		t.Fatalf("InspectExternalTorrent: %v", err)
	}
	if inspectResp.GetInfoHash() != v1Hex {
		t.Fatalf("inspect info_hash=%q, want %q", inspectResp.GetInfoHash(), v1Hex)
	}
	if inspectResp.GetTorrentName() != "test-jazz-album" {
		t.Fatalf("inspect torrent_name=%q, want test-jazz-album", inspectResp.GetTorrentName())
	}
	if len(inspectResp.GetFiles()) != len(tracks) {
		t.Fatalf("inspect files=%d, want %d", len(inspectResp.GetFiles()), len(tracks))
	}
	for i, tf := range inspectResp.GetFiles() {
		if int(tf.GetFileIndex()) != i || tf.GetPath() != tracks[i].name || tf.GetSizeBytes() != uint64(len(tracks[i].data)) {
			t.Fatalf("file[%d] = (%d, %q, %d), want (%d, %q, %d)",
				i, tf.GetFileIndex(), tf.GetPath(), tf.GetSizeBytes(), i, tracks[i].name, len(tracks[i].data))
		}
	}

	// Verify ZERO payload blocks were downloaded during InspectExternalTorrent.
	seederStats := seederTor.Stats()
	if written := seederStats.BytesWrittenData.Int64(); written != 0 {
		t.Fatalf("InspectExternalTorrent downloaded %d payload bytes from seeder, want 0", written)
	}
	if entries, rerr := os.ReadDir(filepath.Join(node.paths.StreamCacheDir, "external")); rerr == nil && len(entries) > 0 {
		t.Fatalf("InspectExternalTorrent must not create stream_cache/external entries, found %d", len(entries))
	}
	if node.swarm.PublicTorrentCount() != 0 {
		t.Fatalf("temporary inspect torrent must be dropped after InspectExternalTorrent, got %d", node.swarm.PublicTorrentCount())
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched (0 torrents), got %d", node.swarm.PrivateTorrentCount())
	}

	// 2. OpenExternalPublicStream on middle track (file_index = 1, non-zero torrent offset).
	openResp, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		MagnetUri: magnetURI,
		FileIndex: 1,
	})
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	wantURL := fmt.Sprintf("%s/stream/external/%s/1", node.httpStream.BaseURL(), v1Hex)
	if openResp.GetInfoHash() != v1Hex {
		t.Fatalf("open info_hash=%q, want %q", openResp.GetInfoHash(), v1Hex)
	}
	if openResp.GetFileIndex() != 1 {
		t.Fatalf("open file_index=%d, want 1", openResp.GetFileIndex())
	}
	if openResp.GetFilePath() != "02-solo.flac" {
		t.Fatalf("open file_path=%q, want 02-solo.flac", openResp.GetFilePath())
	}
	if openResp.GetSizeBytes() != uint64(len(tracks[1].data)) {
		t.Fatalf("open size_bytes=%d, want %d", openResp.GetSizeBytes(), len(tracks[1].data))
	}
	if openResp.GetMimeType() != "audio/flac" {
		t.Fatalf("open mime_type=%q, want audio/flac", openResp.GetMimeType())
	}
	if openResp.GetStreamUrl() != wantURL {
		t.Fatalf("open stream_url=%q, want %q", openResp.GetStreamUrl(), wantURL)
	}
	if openResp.GetSwarmStats() == nil {
		t.Fatal("open swarm_stats must not be nil")
	}

	// Verify HTTP HEAD, 206 (head/mid/tail), 416, and full 200 OK SHA-256 over /stream/external/...
	verifyHTTPStreamRangeAndBody(t, openResp.GetStreamUrl(), "audio/flac", tracks[1].data, tracks[1].sha256)

	// Verify invariants: ephemeral cache populated under storage/stream_cache/external/,
	// zero privateClient torrents, NoUpload==false, and zero SQLite catalog pollution.
	cacheEntries, err := os.ReadDir(filepath.Join(node.paths.StreamCacheDir, "external"))
	if err != nil || len(cacheEntries) == 0 {
		t.Fatalf("expected ephemeral stream_cache/external blocks, err=%v count=%d", err, len(cacheEntries))
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("CRITICAL: external public stream registered on privateClient (%d torrents)", node.swarm.PrivateTorrentCount())
	}
	if node.swarm.PublicTorrentCount() != 1 {
		t.Fatalf("expected 1 torrent on publicClient, got %d", node.swarm.PublicTorrentCount())
	}
	if node.swarm.PublicNoUpload() {
		t.Fatal("CRITICAL: PublicNoUpload must permanently be false (Public Reciprocity Principle)")
	}
	if manifests, merr := node.repo.ListCatalogManifests(ctx, ""); merr != nil || len(manifests) != 0 {
		t.Fatalf("external public stream must never touch SQLite catalog, err=%v count=%d", merr, len(manifests))
	}

	// Verify invalid file_index returns gRPC InvalidArgument.
	if _, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		MagnetUri: magnetURI,
		FileIndex: 99,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for out-of-range file_index, got %v", err)
	}

	// 3. Behavioral Public Reciprocity Proof:
	// Shut down the original seeder completely, then verify a second plain BitTorrent client can
	// download track 2 directly from peerpolisd's publicClient (proving NoUpload=false on the wire).
	closeSeeder()

	leecherDir := filepath.Join(t.TempDir(), "plain-leecher")
	if err := os.MkdirAll(leecherDir, 0o750); err != nil {
		t.Fatalf("MkdirAll leecherDir: %v", err)
	}
	leecher, _ := newPlainLocalBTClient(t, leecherDir)
	defer leecher.Close()

	leechSpec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("leech TorrentSpecFromMetaInfoErr: %v", err)
	}
	leechTor, _, err := leecher.AddTorrentSpec(leechSpec)
	if err != nil {
		t.Fatalf("leecher AddTorrentSpec: %v", err)
	}
	defer leechTor.Drop()
	<-leechTor.GotInfo()

	pubAddr, err := net.ResolveTCPAddr("tcp", node.swarm.PublicListenAddr())
	if err != nil {
		t.Fatalf("ResolveTCPAddr publicClient: %v", err)
	}
	leechTor.AddPeers([]torrent.PeerInfo{{
		Addr:    pubAddr,
		Source:  torrent.PeerSourceDirect,
		Trusted: true,
	}})

	targetFile := leechTor.Files()[1]
	targetFile.Download()
	r := targetFile.NewReader()
	r.SetContext(ctx)
	r.SetResponsive()
	recipBytes, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatalf("plain external leecher failed to download reciprocally from peerpolisd publicClient: %v", err)
	}
	if sha256.Sum256(recipBytes) != tracks[1].sha256 {
		t.Fatalf("reciprocal download from peerpolisd publicClient SHA-256 mismatch")
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain at 0 torrents, got %d", node.swarm.PrivateTorrentCount())
	}
}

// Hermetic offline test (v1+v2 hybrid multi-file album resolved via raw info_hash + local loopback HTTP tracker):
// Verifies BEP 9 hybrid resolution, canonical v2 hash + v1 alias HTTP Range streaming, and zero privateClient touch.
func TestExternalPublicRPCs_HybridV2ViaInfoHashAndLocalTracker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	seederRoot := filepath.Join(t.TempDir(), "hybrid-seeder")
	albumDir := filepath.Join(seederRoot, "hybrid-jazz-album")
	tracks := buildMultiFileAlbumFixture(t, albumDir)

	id, err := ppcrypto.GenerateIdentity("hybrid-fixture", time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	idxRes, err := indexer.IndexPath(ctx, id, indexer.IndexOptions{
		LocalPath:       albumDir,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		GenerateHybrid:  true,
		PieceLength:     64 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexPath hybrid: %v", err)
	}
	v1Hex := idxRes.InfoHashV1.HexString()
	v2Hex := idxRes.InfoHashV2.HexString()

	seeder, seederAddr := newPlainLocalBTClient(t, seederRoot)
	defer seeder.Close()

	spec, err := torrent.TorrentSpecFromMetaInfoErr(idxRes.MetaInfo)
	if err != nil {
		t.Fatalf("TorrentSpecFromMetaInfoErr hybrid: %v", err)
	}
	spec.Storage = torrentstorage.NewFileOpts(torrentstorage.NewFileClientOpts{
		ClientBaseDir:   albumDir,
		PieceCompletion: torrentstorage.NewMapPieceCompletion(),
		UsePartFiles:    g.Some(false),
		DisableMmap:     true,
		TorrentDirMaker: func(dir string, _ *metainfo.Info, _ metainfo.Hash) string { return dir },
		FilePathMaker: func(opts torrentstorage.FilePathMakerOpts) string {
			return filepath.Join(opts.File.BestPath()...)
		},
	})
	seederTor, _, err := seeder.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("seeder AddTorrentSpec hybrid: %v", err)
	}
	<-seederTor.GotInfo()
	seederTor.VerifyDataContext(ctx)
	if seederTor.BytesMissing() != 0 {
		t.Fatalf("hybrid seeder missing %d bytes", seederTor.BytesMissing())
	}

	// Local loopback BEP 3 compact HTTP tracker returning 127.0.0.1:<seederPort>.
	seederTCP, err := net.ResolveTCPAddr("tcp", seederAddr)
	if err != nil {
		t.Fatalf("ResolveTCPAddr seeder: %v", err)
	}
	compactPeer := make([]byte, 6)
	copy(compactPeer[:4], seederTCP.IP.To4())
	binary.BigEndian.PutUint16(compactPeer[4:6], uint16(seederTCP.Port))

	trackerPayload, err := bencode.Marshal(map[string]any{
		"interval": 60,
		"peers":    string(compactPeer),
	})
	if err != nil {
		t.Fatalf("bencode tracker response: %v", err)
	}
	trackerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write(trackerPayload)
	}))
	defer trackerSrv.Close()
	trackerURL := trackerSrv.URL + "/announce"

	node := startExternalTestNode(t, "ext-hybrid-node", true)

	// 1. InspectExternalTorrent via raw v1 info_hash + local tracker URL (no magnet_uri).
	inspectResp, err := node.client.InspectExternalTorrent(ctx, &pbv1.InspectExternalTorrentRequest{
		InfoHash:  v1Hex,
		Trackers:  []string{trackerURL},
		TimeoutMs: 10000,
	})
	if err != nil {
		t.Fatalf("InspectExternalTorrent hybrid: %v", err)
	}
	if inspectResp.GetInfoHash() != v2Hex {
		t.Fatalf("hybrid inspect canonical info_hash=%q, want v2 %q", inspectResp.GetInfoHash(), v2Hex)
	}
	if len(inspectResp.GetFiles()) != len(tracks) {
		t.Fatalf("hybrid inspect files=%d, want %d", len(inspectResp.GetFiles()), len(tracks))
	}
	if got := inspectResp.GetTrackers(); len(got) != 1 || got[0] != trackerURL {
		t.Fatalf("hybrid inspect trackers=%v, want [%q]", got, trackerURL)
	}
	seederStats := seederTor.Stats()
	if written := seederStats.BytesWrittenData.Int64(); written != 0 {
		t.Fatalf("hybrid InspectExternalTorrent downloaded %d payload bytes, want 0", written)
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched, got %d", node.swarm.PrivateTorrentCount())
	}

	// 2. OpenExternalPublicStream via v2 info_hash + local tracker URL on file_index=1.
	openResp, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		InfoHash:  v2Hex,
		Trackers:  []string{trackerURL},
		FileIndex: 1,
	})
	if err != nil {
		t.Fatalf("OpenExternalPublicStream hybrid: %v", err)
	}
	if openResp.GetInfoHash() != v2Hex {
		t.Fatalf("hybrid open info_hash=%q, want %q", openResp.GetInfoHash(), v2Hex)
	}
	if openResp.GetStreamUrl() != fmt.Sprintf("%s/stream/external/%s/1", node.httpStream.BaseURL(), v2Hex) {
		t.Fatalf("unexpected hybrid stream_url: %q", openResp.GetStreamUrl())
	}

	// Verify streaming via canonical v2 URL AND via v1 hash alias URL.
	verifyHTTPStreamRangeAndBody(t, openResp.GetStreamUrl(), "audio/flac", tracks[1].data, tracks[1].sha256)

	v1AliasURL := api.BuildExternalStreamURL(node.httpStream.BaseURL(), v1Hex, 1)
	respAlias, err := (&http.Client{Timeout: 10 * time.Second}).Get(v1AliasURL)
	if err != nil {
		t.Fatalf("GET v1 alias %s: %v", v1AliasURL, err)
	}
	aliasBody, err := io.ReadAll(respAlias.Body)
	_ = respAlias.Body.Close()
	if err != nil || respAlias.StatusCode != http.StatusOK || sha256.Sum256(aliasBody) != tracks[1].sha256 {
		t.Fatalf("v1 alias stream mismatch: status=%d err=%v len=%d", respAlias.StatusCode, err, len(aliasBody))
	}
	if node.swarm.PrivateTorrentCount() != 0 || node.swarm.PublicNoUpload() {
		t.Fatalf("invariants violated: priv=%d noUpload=%v", node.swarm.PrivateTorrentCount(), node.swarm.PublicNoUpload())
	}
}
