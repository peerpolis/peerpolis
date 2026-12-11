package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// m35Clock is a deterministically advanceable clock shared by the token service
// and the HTTP server under test.
type m35Clock struct {
	mu  sync.Mutex
	now time.Time
}

func newM35Clock() *m35Clock {
	return &m35Clock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
}

func (c *m35Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *m35Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// m35FakeDaemon implements remoteDaemon with deterministic canned responses.
type m35FakeDaemon struct {
	mu          sync.Mutex
	node        *pbv1.GetNodeStatusResponse
	transfers   []*pbv1.TransferStatus
	closed      map[string]bool
	closeErr    error
	transferErr error
}

func newM35FakeDaemon() *m35FakeDaemon {
	return &m35FakeDaemon{
		node: &pbv1.GetNodeStatusResponse{
			Version:             "0.54.0",
			UptimeSeconds:       3600,
			UserId:              "m35-user",
			NodePeerId:          "m35-peer",
			DeviceName:          "nas",
			GroupCount:          2,
			ActivePrivateSwarms: 1,
			ActivePublicSwarms:  3,
		},
		transfers: []*pbv1.TransferStatus{
			{
				TransferId: "tr_one", InfoHash: strings.Repeat("a", 64),
				SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT,
				State:           pbv1.TransferState_TRANSFER_STATE_DOWNLOADING,
				BytesDownloaded: 50, TotalBytes: 100, DownloadBps: 2048,
				Seeders: 3, Peers: 4, FilePath: "/data/library/Artist/Album/01 - One.flac",
				UpdatedAtMs: 1_000,
			},
			{
				TransferId: "tr_two", InfoHash: strings.Repeat("b", 64),
				SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
				State:           pbv1.TransferState_TRANSFER_STATE_SEEDING,
				BytesDownloaded: 100, TotalBytes: 100, UploadBps: 4096,
				Paused: true, PauseReason: "seed_goal_ratio",
				FilePath: "/data/library/Artist/Album/02 - Two.flac", UpdatedAtMs: 2_000,
			},
			{
				TransferId: "tr_three", InfoHash: strings.Repeat("c", 64),
				SourceKind:  pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID,
				State:       pbv1.TransferState_TRANSFER_STATE_ERROR,
				UpdatedAtMs: 3_000,
			},
		},
		closed: make(map[string]bool),
	}
}

func (f *m35FakeDaemon) GetNodeStatus(_ context.Context, _ *pbv1.GetNodeStatusRequest) (*pbv1.GetNodeStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.node, nil
}

func (f *m35FakeDaemon) GetTransferStatus(_ context.Context, req *pbv1.GetTransferStatusRequest) (*pbv1.GetTransferStatusResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.transferErr != nil {
		return nil, f.transferErr
	}
	filter := req.GetTransferId()
	out := make([]*pbv1.TransferStatus, 0, len(f.transfers))
	for _, t := range f.transfers {
		if filter == "" || t.GetTransferId() == filter {
			out = append(out, t)
		}
	}
	if filter != "" && len(out) == 0 {
		return nil, status.Error(codes.NotFound, "transfer not found")
	}
	return &pbv1.GetTransferStatusResponse{Transfers: out}, nil
}

func (f *m35FakeDaemon) CloseTransfer(_ context.Context, req *pbv1.CloseTransferRequest) (*pbv1.CloseTransferResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closeErr != nil {
		return nil, f.closeErr
	}
	id := req.GetTransferId()
	found := false
	for _, t := range f.transfers {
		if t.GetTransferId() == id {
			found = true
			break
		}
	}
	if !found {
		return nil, status.Error(codes.NotFound, "transfer not found")
	}
	already := f.closed[id]
	f.closed[id] = true
	return &pbv1.CloseTransferResponse{
		ClosedTransferIds: []string{id},
		ClosedCount:       1,
		AlreadyClosed:     already,
	}, nil
}

// m35FakeLibrary implements MediaServerLibrary over a temporary library root.
type m35FakeLibrary struct {
	root   string
	albums []library.AlbumGroup
	tracks []library.Item
}

func newM35FakeLibrary(t *testing.T) *m35FakeLibrary {
	t.Helper()
	root := t.TempDir()
	dirs := []string{
		filepath.Join(root, "Artist", "Album"),
		filepath.Join(root, "Other", "Other Album"),
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	files := map[string][]byte{
		"Artist/Album/01 - One.flac":     bytes.Repeat([]byte("A"), 4096),
		"Artist/Album/02 - Two.flac":     bytes.Repeat([]byte("B"), 2048),
		"Other/Other Album/01 - Red.ogg": bytes.Repeat([]byte("C"), 1024),
	}
	for rel, data := range files {
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(rel)), data, 0o600); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	lib := &m35FakeLibrary{
		root: root,
		albums: []library.AlbumGroup{
			{AlbumArtist: "Artist", Album: "Album", Year: 2020, ItemCount: 2, DurationMS: 2000},
			{AlbumArtist: "Other", Album: "Other Album", Year: 2021, ItemCount: 1, DurationMS: 1000},
		},
		tracks: []library.Item{
			{ItemID: "itm_" + strings.Repeat("a", 32), RelPath: "Artist/Album/01 - One.flac", Title: "One", Artist: "Artist", AlbumArtist: "Artist", Album: "Album", TrackNo: 1, DiscNo: 1, Year: 2020, SizeBytes: 4096, MIMEType: "audio/flac", DurationMS: 1000, Codec: "flac", BitrateKbps: 900, SampleRateHz: 44100, Channels: 2},
			{ItemID: "itm_" + strings.Repeat("b", 32), RelPath: "Artist/Album/02 - Two.flac", Title: "Two", Artist: "Artist", AlbumArtist: "Artist", Album: "Album", TrackNo: 2, DiscNo: 1, Year: 2020, SizeBytes: 2048, MIMEType: "audio/flac", DurationMS: 1000, Codec: "flac", BitrateKbps: 900, SampleRateHz: 44100, Channels: 2},
			{ItemID: "itm_" + strings.Repeat("c", 32), RelPath: "Other/Other Album/01 - Red.ogg", Title: "Red", Artist: "Other", AlbumArtist: "Other", Album: "Other Album", TrackNo: 1, DiscNo: 1, Year: 2021, SizeBytes: 1024, MIMEType: "audio/ogg", DurationMS: 1000, Codec: "vorbis", BitrateKbps: 320, SampleRateHz: 48000, Channels: 2},
		},
	}
	return lib
}

func (l *m35FakeLibrary) AlbumGroups(context.Context) ([]library.AlbumGroup, error) {
	return l.albums, nil
}

func (l *m35FakeLibrary) Artists(context.Context) ([]library.ArtistGroup, error) {
	seen := map[string]*library.ArtistGroup{}
	order := make([]string, 0, 2)
	for _, album := range l.albums {
		group, ok := seen[album.AlbumArtist]
		if !ok {
			group = &library.ArtistGroup{AlbumArtist: album.AlbumArtist}
			seen[album.AlbumArtist] = group
			order = append(order, album.AlbumArtist)
		}
		group.AlbumCount++
		group.ItemCount += album.ItemCount
	}
	out := make([]library.ArtistGroup, 0, len(order))
	for _, name := range order {
		out = append(out, *seen[name])
	}
	return out, nil
}

func (l *m35FakeLibrary) ArtistAlbums(_ context.Context, albumArtist string) ([]library.AlbumGroup, error) {
	out := make([]library.AlbumGroup, 0, 2)
	for _, album := range l.albums {
		if album.AlbumArtist == albumArtist {
			out = append(out, album)
		}
	}
	return out, nil
}

func (l *m35FakeLibrary) AlbumTracks(_ context.Context, albumArtist, album string) ([]library.Item, error) {
	out := make([]library.Item, 0, 2)
	for _, track := range l.tracks {
		if track.AlbumArtist == albumArtist && track.Album == album {
			out = append(out, track)
		}
	}
	return out, nil
}

func (l *m35FakeLibrary) AlbumByObjectID(_ context.Context, objectID string) (library.AlbumGroup, error) {
	for _, album := range l.albums {
		if library.AlbumObjectID(album.AlbumArtist, album.Album) == objectID {
			return album, nil
		}
	}
	return library.AlbumGroup{}, library.ErrItemNotFound
}

func (l *m35FakeLibrary) ArtistByObjectID(_ context.Context, objectID string) (string, error) {
	for _, album := range l.albums {
		if library.ArtistObjectID(album.AlbumArtist) == objectID {
			return album.AlbumArtist, nil
		}
	}
	return "", library.ErrItemNotFound
}

func (l *m35FakeLibrary) TrackByObjectID(_ context.Context, objectID string) (*library.Item, error) {
	for i := range l.tracks {
		if library.TrackObjectIDFromItem(l.tracks[i].ItemID) == objectID {
			item := l.tracks[i]
			return &item, nil
		}
	}
	return nil, library.ErrItemNotFound
}

func (l *m35FakeLibrary) SystemUpdateID(context.Context) (uint32, error) { return 7, nil }

func (l *m35FakeLibrary) Root() string { return l.root }

// m35Harness is a fully started console over temp storage and fake backends.
type m35Harness struct {
	srv     *RemoteServer
	tokens  *RemoteTokenService
	secret  string
	tokenID string
	clock   *m35Clock
	daemon  *m35FakeDaemon
	library *m35FakeLibrary
	baseURL string
	cancel  context.CancelFunc
	done    chan struct{}
	db      *storage.DB
	dbPath  string
	repo    *storage.Repository
}

func newM35Harness(t *testing.T, mutate func(*RemoteServerOptions)) *m35Harness {
	t.Helper()
	ctx := context.Background()
	clock := newM35Clock()
	dbPath := filepath.Join(t.TempDir(), "db", "peerpolis.db")
	db, err := storage.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(ctx) })
	repo := storage.NewRepository(db)
	tokens, err := NewRemoteTokenService(repo, clock.Now, nil, 100)
	if err != nil {
		t.Fatalf("NewRemoteTokenService: %v", err)
	}
	created, err := tokens.Create(ctx, "test", 0, "")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	daemon := newM35FakeDaemon()
	lib := newM35FakeLibrary(t)
	opts := RemoteServerOptions{
		Bind:                  "127.0.0.1:0",
		Daemon:                daemon,
		Library:               lib,
		Tokens:                tokens,
		Clock:                 clock.Now,
		MaxBodyBytes:          16384,
		RequestsPerSecond:     1000,
		RequestsBurst:         1000,
		AuthFailuresPerMinute: 10,
		TicketTTL:             5 * time.Minute,
	}
	if mutate != nil {
		mutate(&opts)
	}
	srv, err := NewRemoteServer(opts)
	if err != nil {
		t.Fatalf("NewRemoteServer: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(runCtx)
		close(done)
	}()
	h := &m35Harness{
		srv: srv, tokens: tokens, secret: created.Secret, tokenID: created.Info.TokenID, clock: clock,
		daemon: daemon, library: lib, baseURL: "http://" + srv.Addr(),
		cancel: cancel, done: done, db: db, dbPath: dbPath, repo: repo,
	}
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Logf("remote server did not stop within 3s")
		}
	})
	h.waitReady(t)
	return h
}

func (h *m35Harness) waitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		req, err := http.NewRequest(http.MethodGet, h.baseURL+"/", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		resp, err := (&http.Client{Timeout: time.Second}).Do(req)
		if err == nil {
			_ = resp.Body.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("remote control did not become ready: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (h *m35Harness) request(t *testing.T, method, path, token string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	} else {
		reader = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, h.baseURL+path, reader)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, buf.Bytes()
}

func (h *m35Harness) json(t *testing.T, method, path, token string, body []byte) map[string]any {
	t.Helper()
	resp, data := h.request(t, method, path, token, body, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s = %d (%s)", method, path, resp.StatusCode, data)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("decode JSON: %v (%s)", err, data)
	}
	return out
}

// direct builds a request that bypasses the network so RemoteAddr/Host/URL can
// be controlled precisely.
func (h *m35Harness) direct(method, path, host, remoteAddr string, token string, body []byte) *http.Request {
	req, err := http.NewRequest(method, "http://"+host+path, bytes.NewReader(body))
	if err != nil {
		panic(fmt.Sprintf("new direct request: %v", err))
	}
	req.Host = host
	req.RemoteAddr = remoteAddr
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req
}
