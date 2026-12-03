package api_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func startM14APISeeder(t *testing.T, ctx context.Context) (magnetURI, v1Hex string) {
	t.Helper()
	seederDir := filepath.Join(t.TempDir(), "seeder")
	if err := os.MkdirAll(seederDir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	seeder, seederAddr := newPlainLocalBTClient(t, seederDir)
	t.Cleanup(func() { seeder.Close() })
	payload := make([]byte, 64*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand: %v", err)
	}
	filePath := filepath.Join(seederDir, "track.flac")
	if err := os.WriteFile(filePath, payload, 0o640); err != nil {
		t.Fatalf("WriteFile: %v", err)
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
	})
	tor, _, err := seeder.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("AddTorrentSpec: %v", err)
	}
	<-tor.GotInfo()
	tor.VerifyDataContext(ctx)
	v1Hex = mi.HashInfoBytes().HexString()
	return fmt.Sprintf("magnet:?xt=urn:btih:%s&dn=track.flac&x.pe=%s", v1Hex, seederAddr), v1Hex
}

func TestM14CloseTransferGRPCExternalAndWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	magnetURI, v1Hex := startM14APISeeder(t, ctx)
	node := startExternalTestNode(t, "m14-close-grpc", false)
	defer node.stop()

	openResp, err := node.client.OpenExternalPublicStream(ctx, &pbv1.OpenExternalPublicStreamRequest{
		MagnetUri: magnetURI,
		FileIndex: 0,
	})
	if err != nil {
		t.Fatalf("OpenExternalPublicStream: %v", err)
	}
	if openResp.GetInfoHash() != v1Hex {
		t.Fatalf("open info_hash=%q want %q", openResp.GetInfoHash(), v1Hex)
	}
	transferID := "external:" + v1Hex + ":0"
	if _, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: transferID}); err != nil {
		t.Fatalf("GetTransferStatus before close: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	stream, err := node.client.WatchTransfers(watchCtx, &pbv1.WatchTransfersRequest{
		TransferId:    transferID,
		MinIntervalMs: 50,
	})
	if err != nil {
		t.Fatalf("WatchTransfers: %v", err)
	}
	events := make(chan *pbv1.TransferStatusEvent, 32)
	go func() {
		for {
			ev, rerr := stream.Recv()
			if rerr != nil {
				close(events)
				return
			}
			events <- ev
		}
	}()

	// Wait for the initial SNAPSHOT so the close cannot race subscription setup.
	snapshotDeadline := time.After(5 * time.Second)
	for {
		select {
		case <-snapshotDeadline:
			t.Fatal("no SNAPSHOT event delivered via WatchTransfers")
		case ev, ok := <-events:
			if !ok {
				t.Fatal("watch stream closed before SNAPSHOT")
			}
			if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT {
				goto subscribed
			}
		}
	}

subscribed:
	closeResp, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{InfoHash: v1Hex})
	if err != nil {
		t.Fatalf("CloseTransfer: %v", err)
	}
	if closeResp.GetAlreadyClosed() || closeResp.GetClosedCount() != 1 || closeResp.GetClosedTransferIds()[0] != transferID {
		t.Fatalf("unexpected close response: %+v", closeResp)
	}

	ended := 0
	deadline := time.After(5 * time.Second)
	for ended == 0 {
		select {
		case <-deadline:
			t.Fatal("no ENDED event delivered via WatchTransfers")
		case ev, ok := <-events:
			if !ok {
				t.Fatal("watch stream closed before ENDED")
			}
			if ev.GetKind() == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED {
				if ev.GetStatus().GetState() != pbv1.TransferState_TRANSFER_STATE_CANCELED {
					t.Fatalf("ENDED state=%v want CANCELED", ev.GetStatus().GetState())
				}
				ended++
			}
		}
	}

	statusResp, err := node.client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{TransferId: transferID})
	if err != nil || len(statusResp.GetTransfers()) != 1 {
		t.Fatalf("GetTransferStatus after close: err=%v count=%d", err, len(statusResp.GetTransfers()))
	}
	if got := statusResp.GetTransfers()[0].GetState(); got != pbv1.TransferState_TRANSFER_STATE_CANCELED {
		t.Fatalf("final snapshot state=%v want CANCELED", got)
	}

	again, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{InfoHash: v1Hex})
	if err != nil {
		t.Fatalf("repeat CloseTransfer: %v", err)
	}
	if !again.GetAlreadyClosed() || again.GetClosedCount() != 0 {
		t.Fatalf("repeat close response: %+v", again)
	}
}

func TestM14CloseTransferGRPCErrorMapping(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node := startExternalTestNode(t, "m14-close-errors", false)
	defer node.stop()

	if _, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{InfoHash: "not-hex"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad hash code=%v err=%v", status.Code(err), err)
	}
	unknown := strings.Repeat("ab", 32)
	if _, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{InfoHash: unknown}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown hash code=%v err=%v", status.Code(err), err)
	}
	negative := int32(-1)
	if _, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{
		InfoHash: unknown, FileIndex: &negative,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative file_index code=%v err=%v", status.Code(err), err)
	}
	if _, err := node.client.CloseTransfer(ctx, &pbv1.CloseTransferRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty identity code=%v err=%v", status.Code(err), err)
	}
}
