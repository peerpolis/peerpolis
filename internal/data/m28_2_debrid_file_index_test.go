package data

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M28.2: with cached metainfo the file list is known before any provider call,
// so an impossible selection must fail synchronously (InvalidArgument-class), never
// as a transfer that dies later while a dead stream stays resolvable by hash.

func TestM28_2OpenRejectsOutOfRangeWithCachedMetainfo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-2-oob", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 3*64*1024 + 1234},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)

	for _, index := range []int{2, 99, 1 << 20} {
		_, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
			InfoHash:  fx.v1Hex,
			FileIndex: index,
			FilePath:  "01-track.flac",
			SizeBytes: uint64(len(fx.files[1].data)),
			HTTPSURL:  fx.url(1),
			MimeType:  "audio/flac",
		})
		if !errors.Is(err, ErrDebridFileIndexOutOfRange) {
			t.Fatalf("m28.2: file_index %d error = %v, want ErrDebridFileIndexOutOfRange", index, err)
		}
	}

	// A negative index keeps its existing malformed-request classification.
	if _, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash: fx.v1Hex, FileIndex: -1, FilePath: "00-track.flac",
		SizeBytes: uint64(len(fx.files[0].data)), HTTPSURL: fx.url(0),
	}); !errors.Is(err, ErrInvalidDebridSource) {
		t.Fatalf("m28.2: negative file_index error = %v, want ErrInvalidDebridSource", err)
	}

	// No provider byte was requested, no stream was registered, no transfer was created
	// and no per-file cache directory was left behind.
	for i, f := range fx.files {
		if ranges := f.rangeSnapshot(); len(ranges) != 0 {
			t.Fatalf("m28.2: rejected opens reached the provider for file %d: %v", i, ranges)
		}
	}
	if stream := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 99); stream != nil {
		t.Fatal("m28.2: a rejected selection left a resolvable stream")
	}
	if snap := node.swarm.TransferTracker().Snapshot(TransferFilter{InfoHashAliases: []string{fx.v1Hex}}); len(snap) != 0 {
		t.Fatalf("m28.2: rejected selection created transfers: %d", len(snap))
	}
	for _, index := range []int{2, 99} {
		dir := filepath.Join(node.swarm.streamCacheDir, "debrid", fx.v1Hex, strconv.Itoa(index))
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("m28.2: rejected file_index %d left a cache directory (%v)", index, statErr)
		}
	}
}

func TestM28_2SizeMismatchIsSynchronousWithCachedMetainfo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-2-size", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 150 * 1024},
	)

	_, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: 0,
		FilePath:  "00-track.flac",
		SizeBytes: uint64(len(fx.files[0].data) + 1),
		HTTPSURL:  fx.url(0),
		MimeType:  "audio/flac",
	})
	if !errors.Is(err, ErrDebridSizeMismatch) {
		t.Fatalf("m28.2: size mismatch error = %v, want ErrDebridSizeMismatch", err)
	}
	if ranges := fx.files[0].rangeSnapshot(); len(ranges) != 0 {
		t.Fatalf("m28.2: size mismatch reached the provider: %v", ranges)
	}
	if snap := node.swarm.TransferTracker().Snapshot(TransferFilter{InfoHashAliases: []string{fx.v1Hex}}); len(snap) != 0 {
		t.Fatalf("m28.2: size mismatch created transfers: %d", len(snap))
	}
}

// m28_2FailingSource serves a valid size probe and then fails every block read, so
// the stream is created successfully and fails asynchronously in the pump.
func m28_2FailingSource(t *testing.T, size int) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			w.Header().Set("Content-Length", strconv.Itoa(size))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			http.Error(w, "upstream exploded", http.StatusInternalServerError)
		default:
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestM28_2FailedStreamIsNotResolvableAndNeverBlocksAReader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startM2TestNode(t, "m28-2-failed", false)
	defer node.stop()
	fx := m28NewFixture(t, node,
		m28FileSpec{name: "00-track.flac", size: 150 * 1024},
		m28FileSpec{name: "01-track.flac", size: 150 * 1024},
	)
	bad := m28_2FailingSource(t, len(fx.files[0].data))
	badURL := bad.URL + "/debrid/00-track.flac"
	if _, port, err := net.SplitHostPort(bad.Listener.Addr().String()); err != nil || port == "" {
		t.Fatalf("m28.2: failing source address: %v", err)
	}

	info, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: 0,
		FilePath:  "00-track.flac",
		SizeBytes: uint64(len(fx.files[0].data)),
		HTTPSURL:  badURL,
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28.2: open against a failing source must start a transfer: %v", err)
	}
	// Capture the live stream while it is still registered: a reader that already holds
	// this pointer must fail fast after the failure instead of waiting for blocks.
	failedStream := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0)
	if failedStream == nil {
		t.Fatal("m28.2: opened stream is not resolvable while running")
	}
	m28WaitTransfer(t, node.swarm, info.TransferID, pbv1.TransferState_TRANSFER_STATE_ERROR, 20*time.Second)

	if stream := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0); stream != nil {
		t.Fatal("m28.2: a failed stream is still resolvable by hash")
	}
	if stream := node.swarm.lookupDebridStreamByHash(fx.v1Hex, 0); stream == failedStream {
		t.Fatal("m28.2: failed stream still returned by the by-hash lookup")
	}
	// The swarm survives for the sibling file: failure detaches one file, it does not
	// poison the torrent.
	swarm := m28Swarm(t, node.swarm, fx.v1Hex)
	swarm.mu.RLock()
	_, stillStreamed := swarm.streams[0]
	_, regionDetached := swarm.regions[0]
	swarm.mu.RUnlock()
	if stillStreamed || regionDetached {
		t.Fatalf("m28.2: failed file still attached (stream=%v region=%v)", stillStreamed, regionDetached)
	}

	// A reader opened on the captured failed stream must return an error promptly.
	readerErr := make(chan error, 1)
	go func() {
		reader, _, err := failedStream.OpenReader(ctx)
		if reader != nil {
			_ = reader.Close()
		}
		readerErr <- err
	}()
	select {
	case err := <-readerErr:
		if !errors.Is(err, ErrDebridStreamFailed) {
			t.Fatalf("m28.2: reader on failed stream error = %v, want ErrDebridStreamFailed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("m28.2: opening a reader on a failed stream blocked")
	}

	// The sibling file still opens and streams from its own source.
	sibling, err := node.swarm.OpenDebridPublicStream(ctx, DebridStreamRequest{
		InfoHash:  fx.v1Hex,
		FileIndex: 1,
		FilePath:  "01-track.flac",
		SizeBytes: uint64(len(fx.files[1].data)),
		HTTPSURL:  fx.url(1),
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28.2: sibling open after a failure: %v", err)
	}
	m28WaitTransfer(t, node.swarm, sibling.TransferID, pbv1.TransferState_TRANSFER_STATE_SEEDING, 25*time.Second)
}
