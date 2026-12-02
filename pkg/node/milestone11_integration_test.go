package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestMilestone11EmbeddableDebridWiring proves the embeddable node wires loopback-Debrid test
// config through to the gRPC/HTTP data plane and exposes transfer telemetry.
func TestMilestone11EmbeddableDebridWiring(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	payload := bytes.Repeat([]byte("peerpolis-debrid-node-"), 32*1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "track.bin", time.Unix(1_700_000_000, 0), bytes.NewReader(payload))
	}))
	defer srv.Close()

	_, client := startHermeticM9Node(t, Config{
		DeviceName:              "m11-embeddable-node",
		AllowLoopbackDebridHTTP: true,
	})
	hash := sha256.Sum256([]byte("m11-embeddable-debrid"))
	infoHash := hex.EncodeToString(hash[:])

	openResp, err := client.OpenDebridPublicStream(ctx, &pbv1.OpenDebridPublicStreamRequest{
		InfoHash:  infoHash,
		FileIndex: 0,
		FilePath:  "track.bin",
		SizeBytes: uint64(len(payload)),
		HttpsUrl:  srv.URL + "/track.bin?token=node-test",
		MimeType:  "application/octet-stream",
	})
	if err != nil {
		t.Fatalf("OpenDebridPublicStream: %v", err)
	}
	if openResp.GetTransferId() == "" || openResp.GetTransfer().GetSourceKind() != pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID {
		t.Fatalf("unexpected open response: %+v", openResp)
	}

	resp, err := (&http.Client{Timeout: 15 * time.Second}).Get(openResp.GetStreamUrl())
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || !bytes.Equal(body, payload) {
		t.Fatalf("stream mismatch: status=%d err=%v len=%d", resp.StatusCode, err, len(body))
	}

	statusResp, err := client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: openResp.GetTransferId()})
	if err != nil || len(statusResp.GetTransfers()) != 1 {
		t.Fatalf("GetTransferStatus: err=%v count=%d", err, len(statusResp.GetTransfers()))
	}
	if statusResp.GetTransfers()[0].GetBytesDownloaded() != uint64(len(payload)) {
		t.Fatalf("unexpected transfer bytes: %+v", statusResp.GetTransfers()[0])
	}
}
