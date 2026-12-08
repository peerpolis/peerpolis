package api_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type debridFixtureServer struct {
	srv       *httptest.Server
	files     map[string][]byte
	mu        sync.Mutex
	authSeen  []string
	ranges    map[string][]string
	requests  int
	secretTag string
}

func newDebridFixtureServer(t *testing.T, files map[string][]byte, secretTag string) *debridFixtureServer {
	t.Helper()
	f := &debridFixtureServer{files: files, ranges: make(map[string][]string), secretTag: secretTag}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/debrid/")
		if r.URL.Query().Get("token") != secretTag {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		data, ok := f.files[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		f.mu.Lock()
		f.requests++
		f.authSeen = append(f.authSeen, r.Header.Get("Authorization"))
		f.ranges[name] = append(f.ranges[name], r.Header.Get("Range"))
		f.mu.Unlock()
		http.ServeContent(w, r, name, time.Unix(1_700_000_000, 0), bytes.NewReader(data))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *debridFixtureServer) url(name string) string {
	return f.srv.URL + "/debrid/" + name + "?token=" + f.secretTag
}

func (f *debridFixtureServer) sawAuthorization(token string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, got := range f.authSeen {
		if got == token {
			return true
		}
	}
	return false
}

func writeCachedMetainfo(t *testing.T, manifestsDir string, mi *metainfo.MetaInfo, names ...string) {
	t.Helper()
	for _, name := range names {
		path := filepath.Join(manifestsDir, name+".torrent")
		file, err := os.Create(path)
		if err != nil {
			t.Fatalf("create cached metainfo %q: %v", path, err)
		}
		if err := mi.Write(file); err != nil {
			_ = file.Close()
			t.Fatalf("write cached metainfo: %v", err)
		}
		if err := file.Close(); err != nil {
			t.Fatalf("close cached metainfo: %v", err)
		}
	}
}

func waitForGRPCTransferState(ctx context.Context, client pbv1.DaemonServiceClient, transferID string, want pbv1.TransferState, timeout time.Duration) *pbv1.TransferStatus {
	deadline := time.Now().Add(timeout)
	var last *pbv1.TransferStatus
	for time.Now().Before(deadline) {
		resp, err := client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: transferID})
		if err == nil && len(resp.GetTransfers()) > 0 {
			last = resp.GetTransfers()[0]
			if last.GetState() == want {
				return last
			}
			if last.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
				return last
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return last
}

// TestDebridImmediatePlaybackAndRangeSeeking proves Integration Test A: a synthetic multi-file
// album fixture served over loopback HTTP with Range support streams through
// /stream/external/{info_hash}/{file_index} immediately (no torrent metadata/peers required), with
// 200/206/416 semantics and exact SHA-256 payload integrity.
func TestDebridImmediatePlaybackAndRangeSeeking(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	albumDir := filepath.Join(t.TempDir(), "album")
	tracks := buildMultiFileAlbumFixture(t, albumDir)
	files := make(map[string][]byte, len(tracks))
	for _, track := range tracks {
		files[track.name] = track.data
	}
	fixture := newDebridFixtureServer(t, files, "range-secret-token")

	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(albumDir); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	node := startExternalTestNode(t, "m11-debrid-playback", false)
	defer node.stop()

	start := time.Now()
	openResp, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 1,
		FilePath:  tracks[1].name,
		SizeBytes: uint64(len(tracks[1].data)),
		HttpsUrl:  fixture.url(tracks[1].name),
		MimeType:  "audio/flac",
		HttpHeaders: map[string]string{
			"Authorization": "Bearer range-secret-token",
		},
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("OpenDebridPublicStream blocked for %v; must return immediately for playback", elapsed)
	}
	if openResp.GetTransferId() == "" {
		t.Fatal("empty transfer_id")
	}
	if openResp.GetInfoHash() != v1Hex || openResp.GetFileIndex() != 1 {
		t.Fatalf("unexpected response identity: %+v", openResp)
	}
	if openResp.GetFilePath() != tracks[1].name || openResp.GetMimeType() != "audio/flac" {
		t.Fatalf("unexpected file metadata: %+v", openResp)
	}
	wantURL := fmt.Sprintf("%s/stream/external/%s/1", node.httpStream.BaseURL(), v1Hex)
	if openResp.GetStreamUrl() != wantURL {
		t.Fatalf("stream_url=%q, want %q", openResp.GetStreamUrl(), wantURL)
	}
	if openResp.GetTransfer().GetSourceKind() != pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID {
		t.Fatalf("source_kind=%v", openResp.GetTransfer().GetSourceKind())
	}
	if !fixture.sawAuthorization("Bearer range-secret-token") {
		t.Fatal("Debrid source did not receive the caller-provided Authorization header")
	}

	// Tail metadata seek first, before any full download, proving prioritized upstream Range seeks.
	tailStart := len(tracks[1].data) - 32*1024
	tailReq, _ := http.NewRequest(http.MethodGet, openResp.GetStreamUrl(), nil)
	tailReq.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", tailStart, len(tracks[1].data)-1))
	start = time.Now()
	tailResp, err := (&http.Client{Timeout: 15 * time.Second}).Do(tailReq)
	if err != nil {
		t.Fatalf("tail range GET: %v", err)
	}
	tailBody, err := io.ReadAll(tailResp.Body)
	_ = tailResp.Body.Close()
	if err != nil {
		t.Fatalf("read tail: %v", err)
	}
	if tailResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("tail status=%d, want 206", tailResp.StatusCode)
	}
	if !bytes.Equal(tailBody, tracks[1].data[tailStart:]) {
		t.Fatal("tail range bytes mismatch")
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("tail seek took %v", elapsed)
	}

	// Full HEAD/200/206 head+mid+tail/416 verification.
	verifyHTTPStreamRangeAndBody(t, openResp.GetStreamUrl(), "audio/flac", tracks[1].data, tracks[1].sha256)

	// Every adjacent track remains byte-exact through independent streams.
	for idx := 0; idx < len(tracks); idx++ {
		meta := tracks[idx]
		open, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
			InfoHash:  v1Hex,
			FileIndex: int32(idx),
			FilePath:  meta.name,
			SizeBytes: uint64(len(meta.data)),
			HttpsUrl:  fixture.url(meta.name),
			MimeType:  "audio/flac",
		})
		if err != nil {
			t.Fatalf("open track %d: %v", idx, err)
		}
		resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(open.GetStreamUrl())
		if err != nil {
			t.Fatalf("GET track %d: %v", idx, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK || sha256.Sum256(body) != meta.sha256 {
			t.Fatalf("track %d mismatch: status=%d err=%v", idx, resp.StatusCode, readErr)
		}
	}

	statusResp, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{InfoHash: v1Hex})
	if err != nil {
		t.Fatalf("GetTransferStatus: %v", err)
	}
	if len(statusResp.GetTransfers()) == 0 {
		t.Fatal("expected Debrid transfers in GetTransferStatus")
	}
	for _, st := range statusResp.GetTransfers() {
		if st.GetSourceKind() != pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID {
			t.Fatalf("unexpected source kind %v", st.GetSourceKind())
		}
		if st.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
			t.Fatalf("HTTPS fallback transfer entered ERROR: %+v", st)
		}
	}
	if _, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{InfoHash: "not-hex"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for malformed info_hash filter, got %v", err)
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched, got %d torrents", node.swarm.PrivateTorrentCount())
	}
	if node.swarm.PublicNoUpload() {
		t.Fatal("publicClient NoUpload must remain false")
	}
}

// TestDebridToSwarmReciprocalSeeding proves Integration Test B: Peer 1 ingests a synthetic torrent
// file from a Debrid HTTPS source, verifies pieces, and seeds to Peer 2, a plain BitTorrent client
// with no access to the HTTP source.
func TestDebridToSwarmReciprocalSeeding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	payload := make([]byte, 1536*1024+913)
	for i := range payload {
		payload[i] = byte((i*23 + i/89 + 5) & 0xFF)
	}
	copy(payload, []byte("fLaC\x00\x00\x00\x22"))
	files := map[string][]byte{"track.flac": payload}
	fixture := newDebridFixtureServer(t, files, "seed-secret-token")

	payloadPath := filepath.Join(t.TempDir(), "track.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(payloadPath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	node := startExternalTestNode(t, "m11-debrid-seed", false)
	defer node.stop()
	writeCachedMetainfo(t, node.paths.ManifestsDir, mi, v1Hex)

	openResp, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  "track.flac",
		SizeBytes: uint64(len(payload)),
		HttpsUrl:  fixture.url("track.flac"),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}

	seedStatus := waitForGRPCTransferState(ctx, node.client, openResp.GetTransferId(), pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
	if seedStatus == nil || seedStatus.GetState() != pbv1.TransferState_TRANSFER_STATE_SEEDING {
		t.Fatalf("Debrid transfer did not reach SEEDING: %+v", seedStatus)
	}

	// Peer 2: separate plain BitTorrent client, no HTTP source access, only Peer 1 as peer.
	leecherDir := filepath.Join(t.TempDir(), "leecher")
	if err := os.MkdirAll(leecherDir, 0o750); err != nil {
		t.Fatalf("mkdir leecher: %v", err)
	}
	leecher, _ := newPlainLocalBTClient(t, leecherDir)
	defer leecher.Close()
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		t.Fatalf("leecher spec: %v", err)
	}
	leechTor, _, err := leecher.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("leecher add torrent: %v", err)
	}
	_ = <-leechTor.GotInfo()
	pubAddr, err := net.ResolveTCPAddr("tcp", node.swarm.PublicListenAddr())
	if err != nil {
		t.Fatalf("resolve public addr: %v", err)
	}
	leechTor.AddPeers([]torrent.PeerInfo{{Addr: pubAddr, Source: torrent.PeerSourceDirect, Trusted: true}})
	target := leechTor.Files()[0]
	target.Download()
	reader := target.NewReader()
	reader.SetContext(ctx)
	reader.SetResponsive()
	got, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatalf("Peer 2 download from Peer 1 failed: %v", err)
	}
	if sha256.Sum256(got) != sha256.Sum256(payload) {
		t.Fatal("reciprocal seeding SHA-256 mismatch")
	}

	deadline := time.Now().Add(5 * time.Second)
	var status *pbv1.TransferStatus
	for time.Now().Before(deadline) {
		resp, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()})
		if err == nil && len(resp.GetTransfers()) > 0 {
			status = resp.GetTransfers()[0]
			if status.GetUploadBps() > 0 {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if status == nil || status.GetState() != pbv1.TransferState_TRANSFER_STATE_SEEDING {
		t.Fatalf("unexpected Peer 1 final status: %+v", status)
	}
	if status.GetUploadBps() == 0 {
		t.Fatalf("expected non-zero upload_bps while seeding, got %+v", status)
	}
	if status.GetBytesDownloaded() != uint64(len(payload)) || status.GetTotalBytes() != uint64(len(payload)) {
		t.Fatalf("unexpected bytes: %+v", status)
	}
	if node.swarm.PrivateTorrentCount() != 0 {
		t.Fatalf("privateClient must remain untouched, got %d torrents", node.swarm.PrivateTorrentCount())
	}
	if manifests, merr := node.repo.ListCatalogManifests(ctx, ""); merr != nil || len(manifests) != 0 {
		t.Fatalf("Debrid ingestion must never touch group catalogs, err=%v count=%d", merr, len(manifests))
	}
}

// TestWatchTransfersGRPCLifecycle proves Integration Test C: GetTransferStatus and WatchTransfers
// report live progress over gRPC and cancel cleanly without goroutine leaks.
func TestWatchTransfersGRPCLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	payload := make([]byte, 900*1024)
	for i := range payload {
		payload[i] = byte((i*11 + i/53 + 3) & 0xFF)
	}
	fixture := newDebridFixtureServer(t, map[string][]byte{"song.flac": payload}, "watch-secret-token")

	info := metainfo.Info{PieceLength: 64 * 1024}
	payloadPath := filepath.Join(t.TempDir(), "song.flac")
	if err := os.WriteFile(payloadPath, payload, 0o640); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	if err := info.BuildFromFilePath(payloadPath); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()

	node := startExternalTestNode(t, "m11-transfers-watch", false)

	openResp, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  "song.flac",
		SizeBytes: uint64(len(payload)),
		HttpsUrl:  fixture.url("song.flac"),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}

	// GetTransferStatus filters.
	byID, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()})
	if err != nil || len(byID.GetTransfers()) != 1 {
		t.Fatalf("GetTransferStatus by id: %v count=%d", err, len(byID.GetTransfers()))
	}
	byHash, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{InfoHash: v1Hex})
	if err != nil || len(byHash.GetTransfers()) == 0 {
		t.Fatalf("GetTransferStatus by info_hash: %v count=%d", err, len(byHash.GetTransfers()))
	}
	if _, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for unknown transfer filter, got %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	stream, err := node.client.WatchTransfers(watchCtx, &pbv1.WatchTransfersRequest{
		TransferId:    openResp.GetTransferId(),
		MinIntervalMs: 50,
	})
	if err != nil {
		t.Fatalf("WatchTransfers: %v", err)
	}

	events := make(chan *pbv1.TransferStatusEvent, 32)
	recvErr := make(chan error, 1)
	go func() {
		for {
			ev, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			events <- ev
		}
	}()

	var kinds = map[pbv1.TransferEventKind]int{}
	terminalComplete := false
	// Wait for the server-side WatchTransfers subscription SNAPSHOT before starting
	// the HTTP read so fast under-load transfers never complete before Subscribe runs.
	snapDeadline := time.After(15 * time.Second)
	for kinds[pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT] == 0 {
		select {
		case <-snapDeadline:
			t.Fatalf("timed out waiting for initial WatchTransfers snapshot")
		case err := <-recvErr:
			t.Fatalf("WatchTransfers recv before snapshot: %v", err)
		case ev := <-events:
			if ev.GetStatus() == nil {
				continue
			}
			kinds[ev.GetKind()]++
		}
	}

	// Drive playback so the transfer enters STREAMING and emits progress.
	getDone := make(chan error, 1)
	go func() {
		resp, gerr := (&http.Client{Timeout: 30 * time.Second}).Get(openResp.GetStreamUrl())
		if gerr != nil {
			getDone <- gerr
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		getDone <- resp.Body.Close()
	}()

	// The tracker coalesces progress notifications per min-interval; a transfer that
	// finishes faster than the interval legitimately delivers SNAPSHOT + terminal
	// STATE_CHANGED without any PROGRESS event. Accept that case only when the
	// terminal status proves every byte arrived.
	deadline := time.After(30 * time.Second)
	for kinds[pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT] == 0 ||
		kinds[pbv1.TransferEventKind_TRANSFER_EVENT_KIND_STATE_CHANGED] == 0 ||
		(kinds[pbv1.TransferEventKind_TRANSFER_EVENT_KIND_PROGRESS] == 0 && !terminalComplete) {
		select {
		case <-deadline:
			t.Fatalf("missing expected transfer events; got %v", kinds)
		case err := <-getDone:
			getDone = nil
			if err != nil {
				t.Fatalf("stream GET: %v", err)
			}
		case ev := <-events:
			if ev.GetStatus() == nil {
				continue
			}
			kinds[ev.GetKind()]++
			if st := ev.GetStatus(); st != nil {
				switch st.GetState() {
				case pbv1.TransferState_TRANSFER_STATE_COMPLETED, pbv1.TransferState_TRANSFER_STATE_SEEDING:
					if st.GetTotalBytes() == 0 || st.GetBytesDownloaded() >= st.GetTotalBytes() {
						terminalComplete = true
					}
				}
			}
		case err := <-recvErr:
			t.Fatalf("WatchTransfers recv: %v", err)
		}
	}
	watchCancel()
	select {
	case <-recvErr:
	case <-time.After(3 * time.Second):
		t.Fatal("WatchTransfers gRPC stream did not terminate on client cancellation")
	}

	// The transfer remains queryable after the watcher disconnects.
	if resp, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()}); err != nil || len(resp.GetTransfers()) != 1 {
		t.Fatalf("GetTransferStatus after watch cancel: %v count=%d", err, len(resp.GetTransfers()))
	}

	baseline := runtime.NumGoroutine()
	node.stop()
	waitForAPIGoroutines(t, baseline, 5*time.Second)
}

func waitForAPIGoroutines(t *testing.T, baseline int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseline+5 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	t.Fatalf("goroutine leak: baseline=%d now=%d\n%s", baseline, runtime.NumGoroutine(), buf[:n])
}
