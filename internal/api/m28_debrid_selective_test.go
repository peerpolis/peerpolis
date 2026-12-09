package api_test

import (
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// m28GRPCFixture builds a cached-metainfo multi-file torrent plus its loopback source server.
func m28GRPCFixture(t *testing.T, node *externalTestNode, albumDir string) ([]albumTrackFixture, *debridFixtureServer, string) {
	t.Helper()
	tracks := buildMultiFileAlbumFixture(t, albumDir)
	files := make(map[string][]byte, len(tracks))
	for _, track := range tracks {
		files[track.name] = track.data
	}
	fixture := newDebridFixtureServer(t, files, "m28-grpc-secret")

	info := metainfo.Info{PieceLength: 64 * 1024}
	if err := info.BuildFromFilePath(albumDir); err != nil {
		t.Fatalf("m28: build metainfo: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("m28: bencode info: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	v1Hex := mi.HashInfoBytes().HexString()
	if len(info.Files) != len(tracks) {
		t.Fatalf("m28: torrent files %d != fixture tracks %d", len(info.Files), len(tracks))
	}
	for i := range info.Files {
		if got := info.Files[i].Path; len(got) == 0 || got[len(got)-1] != tracks[i].name {
			t.Fatalf("m28: torrent file %d path %v != fixture track %q", i, got, tracks[i].name)
		}
	}
	writeCachedMetainfo(t, node.paths.ManifestsDir, mi, v1Hex)
	return tracks, fixture, v1Hex
}

func m28GRPCOpen(ctx context.Context, client pbv1.DaemonServiceClient, hash string, fixture *debridFixtureServer, tracks []albumTrackFixture, index int32) (*pbv1.OpenDebridPublicStreamResponse, error) {
	// Out-of-range indexes are validated after metainfo resolves; give them a valid source so
	// only the index itself is invalid.
	source := 0
	if index >= 0 && int(index) < len(tracks) {
		source = int(index)
	}
	return client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  hash,
		FileIndex: index,
		FilePath:  tracks[source].name,
		SizeBytes: uint64(len(tracks[source].data)),
		HttpsUrl:  fixture.url(tracks[source].name),
		MimeType:  "audio/flac",
	})
}

// m28RequireGRPCState waits for a transfer to reach want and fails otherwise. The shared helper
// returns early for ERROR states, so callers must assert the state itself, not just non-nil.
func m28RequireGRPCState(t *testing.T, ctx context.Context, client pbv1.DaemonServiceClient, transferID string, want pbv1.TransferState, timeout time.Duration) *pbv1.TransferStatus {
	t.Helper()
	st := waitForGRPCTransferState(ctx, client, transferID, want, timeout)
	if st == nil || st.GetState() != want {
		t.Fatalf("m28: transfer %s state = %+v, want %s", transferID, st, want)
	}
	return st
}

// TestM28OpenDebridPublicStreamSelectionValidation pins the selection validation surface: the
// only synchronous selection error is a negative file_index (and a size mismatch); an
// out-of-range index fails asynchronously in the transfer state.
func TestM28OpenDebridPublicStreamSelectionValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startExternalTestNode(t, "m28-grpc-validation", false)
	defer node.stop()
	tracks, fixture, v1Hex := m28GRPCFixture(t, node, filepath.Join(t.TempDir(), "album"))

	// 1. Negative file_index is rejected synchronously.
	if _, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, -1); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("m28: negative file_index code = %v, want InvalidArgument", status.Code(err))
	}

	// 2. A size mismatch against the upstream probe is rejected synchronously.
	if _, err := node.client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  v1Hex,
		FileIndex: 0,
		FilePath:  tracks[0].name,
		SizeBytes: uint64(len(tracks[0].data) + 1),
		HttpsUrl:  fixture.url(tracks[0].name),
		MimeType:  "audio/flac",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("m28: size mismatch code = %v, want InvalidArgument", status.Code(err))
	}

	// 3. An out-of-range index is only knowable after metainfo resolves: the open RPC may
	//    succeed, but the transfer must terminate in ERROR with a sanitized message.
	openResp, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, 99)
	if err != nil {
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("m28: out-of-range file_index failed unexpectedly: %v", err)
		}
		return
	}
	var last *pbv1.TransferStatus
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		resp, gerr := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()})
		if gerr == nil && len(resp.GetTransfers()) > 0 {
			last = resp.GetTransfers()[0]
			if last.GetState() == pbv1.TransferState_TRANSFER_STATE_ERROR {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if last == nil || last.GetState() != pbv1.TransferState_TRANSFER_STATE_ERROR {
		t.Fatalf("m28: out-of-range file_index did not fail the transfer: %+v", last)
	}
	if msg := last.GetErrorMessage(); msg == "" || strings.Contains(msg, "?token=") {
		t.Fatalf("m28: unexpected sanitized error message %q", msg)
	}
	_, _ = node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{TransferId: openResp.GetTransferId()})
}

// TestM28OpenDebridPublicStreamLegacyRequestUnchanged proves the untouched 9-field request shape
// still opens and streams exactly as an older client expects.
func TestM28OpenDebridPublicStreamLegacyRequestUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	node := startExternalTestNode(t, "m28-grpc-legacy", false)
	defer node.stop()
	tracks, fixture, v1Hex := m28GRPCFixture(t, node, filepath.Join(t.TempDir(), "album"))

	openResp, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, 1)
	if err != nil {
		t.Fatalf("m28: legacy 9-field open failed: %v", err)
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Get(openResp.GetStreamUrl())
	if err != nil {
		t.Fatalf("m28: GET stream: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("m28: stream status=%d err=%v", resp.StatusCode, readErr)
	}
	if sha256.Sum256(body) != tracks[1].sha256 {
		t.Fatal("m28: stream body mismatch")
	}
	_, _ = node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{TransferId: openResp.GetTransferId()})
}

// TestM28OpenDebridPublicStreamReopenAfterCloseGRPC is the caller-visible regression: re-opening a
// file whose transfer was closed while a sibling file still streamed must succeed, not return
// AlreadyExists (ErrDebridTorrentConflict). The surviving sibling must not be poisoned.
func TestM28OpenDebridPublicStreamReopenAfterCloseGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	node := startExternalTestNode(t, "m28-grpc-reopen", false)
	defer node.stop()
	tracks, fixture, v1Hex := m28GRPCFixture(t, node, filepath.Join(t.TempDir(), "album"))

	first, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, 0)
	if err != nil {
		t.Fatalf("m28: open file 0: %v", err)
	}
	second, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, 1)
	if err != nil {
		t.Fatalf("m28: open file 1: %v", err)
	}
	m28RequireGRPCState(t, ctx, node.client, first.GetTransferId(), pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)
	m28RequireGRPCState(t, ctx, node.client, second.GetTransferId(), pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)

	if _, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{TransferId: first.GetTransferId()}); err != nil {
		t.Fatalf("m28: close file 0 transfer: %v", err)
	}

	reopened, err := m28GRPCOpen(ctx, node.client, v1Hex, fixture, tracks, 0)
	if err != nil {
		t.Fatalf("m28: re-open file 0 after per-file close failed: %v", err)
	}
	m28RequireGRPCState(t, ctx, node.client, reopened.GetTransferId(), pbv1.TransferState_TRANSFER_STATE_SEEDING, 30*time.Second)
	m28RequireGRPCState(t, ctx, node.client, second.GetTransferId(), pbv1.TransferState_TRANSFER_STATE_SEEDING, 10*time.Second)
	_, _ = node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{TransferId: second.GetTransferId()})
	_, _ = node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{TransferId: reopened.GetTransferId()})
}
