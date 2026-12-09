package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M28.2: with cached metainfo, an out-of-range file_index is an InvalidArgument
// before any provider probe, and it creates no transfer. The dead source URL proves
// ordering: a code that probed first would surface Unavailable instead.
func TestM28_2OutOfRangeIsSynchronousGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := startExternalTestNode(t, "m28-2-grpc-oob", false)
	defer node.stop()
	tracks, _, v1Hex := m28GRPCFixture(t, node, filepath.Join(t.TempDir(), "album"))

	// SizeBytes is unknown and the source is dead, so a code that probed first would
	// return an upstream error; the cached metainfo check must win instead.
	for _, index := range []int32{int32(len(tracks)), 99, 1 << 20} {
		_, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
			InfoHash:  v1Hex,
			FileIndex: index,
			FilePath:  tracks[0].name,
			HttpsUrl:  "http://127.0.0.1:1/dead-source",
			MimeType:  "audio/flac",
		})
		if code := status.Code(err); code != codes.InvalidArgument {
			t.Fatalf("m28.2: file_index %d code = %v, want InvalidArgument (%v)", index, code, err)
		}
	}
	if _, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{InfoHash: v1Hex}); status.Code(err) != codes.NotFound {
		t.Fatalf("m28.2: rejected opens created a transfer: %v", err)
	}

	// Contrast: a valid index with an unknown size and a dead source must still reach the
	// probe and fail as an upstream error, proving the validation did not swallow real work.
	if _, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  tracks[0].name,
		HttpsUrl:  "http://127.0.0.1:1/dead-source",
		MimeType:  "audio/flac",
	}); status.Code(err) != codes.Unavailable {
		t.Fatalf("m28.2: valid index with a dead source must fail upstream (Unavailable), got %v (%v)", status.Code(err), err)
	}
}

// newFailingDebridSource answers the size probe and then fails every block read, so a
// stream is created and fails asynchronously in the pump.
func newFailingDebridSource(t *testing.T, size int) *httptest.Server {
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

// A failed stream must stop being resolvable: the HTTP stream endpoint answers with an
// error instead of resolving the dead stream and blocking on its stopped pump.
func TestM28_2FailedStreamIsNotServedByTheStreamEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	node := startExternalTestNode(t, "m28-2-grpc-failed", false)
	defer node.stop()
	tracks, _, v1Hex := m28GRPCFixture(t, node, filepath.Join(t.TempDir(), "album"))
	failing := newFailingDebridSource(t, len(tracks[0].data))

	openResp, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  tracks[0].name,
		SizeBytes: uint64(len(tracks[0].data)),
		HttpsUrl:  failing.URL + "/debrid/" + tracks[0].name,
		MimeType:  "audio/flac",
	})
	if err != nil {
		t.Fatalf("m28.2: open against a failing source must start a transfer: %v", err)
	}

	deadline := time.Now().Add(20 * time.Second)
	for {
		st, statErr := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()})
		if statErr == nil && len(st.GetTransfers()) > 0 &&
			st.GetTransfers()[0].GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("m28.2: failing transfer did not reach ERROR: %v", statErr)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// The loopback stream URL must not hand out a reader for the dead stream. The daemon
	// answers with an error status (not a hanging body), so this call returns.
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(openResp.GetStreamUrl())
	if err != nil {
		t.Fatalf("m28.2: stream endpoint did not answer: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("m28.2: stream endpoint served a failed transfer with status 200")
	}
}
