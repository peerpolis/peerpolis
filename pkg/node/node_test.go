package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestMilestone6A_EmbeddableNodeLifecycle verifies Integration Test B:
// Programmatically starts two pure-Go pkg/node.Node instances in-process on ephemeral loopback
// ports, verifies gRPC and HTTP Range streaming proxy readiness, and verifies clean Stop(ctx)
// shutdown with zero goroutine leaks under go test -race and CGO_ENABLED=0.
func TestMilestone6A_EmbeddableNodeLifecycle(t *testing.T) {
	ctx := context.Background()

	// Allow any prior test goroutines to settle before taking baseline snapshot.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)

	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	newHermeticNode := func(name string) *Node {
		t.Helper()
		n, err := New(ctx, Config{
			DataDir:                t.TempDir(),
			GRPCAddr:               "127.0.0.1:0",
			HTTPStreamAddr:         "127.0.0.1:0",
			P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
			PrivateDirectAddr:      "127.0.0.1:0",
			PublicListenAddr:       "127.0.0.1:0",
			DeviceName:             name,
			Passphrase:             "test-embed-passphrase",
			DisableMDNS:            true,
			DisableDHT:             true,
			DisableNAT:             true,
			DisablePublicBTNetwork: true,
			Logger:                 discardLogger,
		})
		if err != nil {
			t.Fatalf("node.New(%s): %v", name, err)
		}
		if err := n.Start(ctx); err != nil {
			_ = n.Stop(ctx)
			t.Fatalf("node.Start(%s): %v", name, err)
		}
		return n
	}

	node1 := newHermeticNode("embed-node-1")
	node2 := newHermeticNode("embed-node-2")

	// Verify distinct bound loopback endpoints.
	if node1.GRPCAddr() == "" || node2.GRPCAddr() == "" || node1.GRPCAddr() == node2.GRPCAddr() {
		t.Fatalf("expected distinct non-empty GRPCAddr: node1=%q node2=%q", node1.GRPCAddr(), node2.GRPCAddr())
	}
	if node1.StreamBaseURL() == "" || node2.StreamBaseURL() == "" || node1.StreamBaseURL() == node2.StreamBaseURL() {
		t.Fatalf("expected distinct non-empty StreamBaseURL: node1=%q node2=%q", node1.StreamBaseURL(), node2.StreamBaseURL())
	}
	if !strings.HasPrefix(node1.StreamBaseURL(), "http://127.0.0.1:") || !strings.HasPrefix(node2.StreamBaseURL(), "http://127.0.0.1:") {
		t.Fatalf("expected loopback StreamBaseURLs, got %q and %q", node1.StreamBaseURL(), node2.StreamBaseURL())
	}

	// Verify gRPC readiness on both nodes.
	dialAndCheck := func(n *Node) pbv1.DaemonServiceClient {
		t.Helper()
		conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("grpc.NewClient(%s): %v", n.GRPCAddr(), err)
		}
		t.Cleanup(func() { _ = conn.Close() })

		client := pbv1.NewDaemonServiceClient(conn)
		rpcCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()

		pingResp, err := client.Ping(rpcCtx, &pbv1.PingRequest{})
		if err != nil {
			t.Fatalf("Ping(%s): %v", n.GRPCAddr(), err)
		}
		if pingResp.GetVersion() == "" {
			t.Fatalf("expected non-empty daemon version from Ping")
		}

		statusResp, err := client.GetNodeStatus(rpcCtx, &pbv1.GetNodeStatusRequest{})
		if err != nil {
			t.Fatalf("GetNodeStatus(%s): %v", n.GRPCAddr(), err)
		}
		if statusResp.GetGrpcAddr() != n.GRPCAddr() {
			t.Fatalf("GetNodeStatus.GrpcAddr = %q, want %q", statusResp.GetGrpcAddr(), n.GRPCAddr())
		}
		if statusResp.GetHttpStreamBaseUrl() != n.StreamBaseURL() {
			t.Fatalf("GetNodeStatus.HttpStreamBaseUrl = %q, want %q", statusResp.GetHttpStreamBaseUrl(), n.StreamBaseURL())
		}
		if statusResp.GetUserId() != n.UserID() || statusResp.GetNodePeerId() != n.PeerID() {
			t.Fatalf("identity mismatch between Node accessors and GetNodeStatus")
		}
		return client
	}

	client1 := dialAndCheck(node1)
	_ = dialAndCheck(node2)

	// Verify HTTP Range streaming proxy readiness with a real mounted file on node1
	// and a 404 probe on node2.
	httpTransport := &http.Transport{DisableKeepAlives: true}
	httpClient := &http.Client{Transport: httpTransport, Timeout: 5 * time.Second}

	sampleBytes := bytes.Repeat([]byte("PEERPOLIS-M6A-STREAM-"), 2048)
	sampleFile := filepath.Join(t.TempDir(), "sample.bin")
	if err := os.WriteFile(sampleFile, sampleBytes, 0o600); err != nil {
		t.Fatalf("write sample file: %v", err)
	}

	rpcCtx, rpcCancel := context.WithTimeout(ctx, 10*time.Second)
	groupsResp, err := client1.ListGroups(rpcCtx, &pbv1.ListGroupsRequest{})
	if err != nil || len(groupsResp.GetGroups()) == 0 {
		rpcCancel()
		t.Fatalf("node1 ListGroups failed: %v", err)
	}
	selfGroupID := groupsResp.GetGroups()[0].GetGroupId()

	shareResp, err := client1.AddShare(rpcCtx, &pbv1.AddShareRequest{
		GroupId:         selfGroupID,
		LocalPath:       sampleFile,
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	rpcCancel()
	if err != nil {
		t.Fatalf("node1 AddShare: %v", err)
	}
	if len(shareResp.GetManifest().GetFiles()) != 1 {
		t.Fatalf("expected 1 indexed file, got %d", len(shareResp.GetManifest().GetFiles()))
	}
	piecesRootHex := hex.EncodeToString(shareResp.GetManifest().GetFiles()[0].GetPiecesRoot())

	streamURL := node1.StreamBaseURL() + "/stream/" + selfGroupID + "/" + piecesRootHex
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Range", "bytes=0-63")
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP Range GET on node1: %v", err)
	}
	gotBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read node1 stream body: %v", err)
	}
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("node1 stream status = %d, want 206 Partial Content", resp.StatusCode)
	}
	if !bytes.Equal(gotBody, sampleBytes[:64]) {
		t.Fatalf("node1 stream range bytes mismatch")
	}

	// Probe node2's HTTP streaming endpoint with an unknown pieces_root (expects 404).
	unknownHash := strings.Repeat("a", 64)
	resp2, err := httpClient.Get(node2.StreamBaseURL() + "/stream/nonexistent/" + unknownHash)
	if err != nil {
		t.Fatalf("HTTP probe on node2: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound && resp2.StatusCode != http.StatusForbidden {
		t.Fatalf("node2 probe status = %d, want 404 or 403", resp2.StatusCode)
	}
	httpTransport.CloseIdleConnections()

	// Graceful shutdown on both nodes + verify Stop is idempotent.
	stopCtx, stopCancel := context.WithTimeout(ctx, 10*time.Second)
	defer stopCancel()

	if err := node1.Stop(stopCtx); err != nil {
		t.Fatalf("node1.Stop: %v", err)
	}
	if err := node1.Stop(stopCtx); err != nil {
		t.Fatalf("second node1.Stop (idempotency): %v", err)
	}
	if err := node2.Stop(stopCtx); err != nil {
		t.Fatalf("node2.Stop: %v", err)
	}

	// Verify zero lingering PeerPolis / node subsystem goroutines after Stop(ctx).
	deadline := time.Now().Add(5 * time.Second)
	for {
		leaked := findLeakedNodeGoroutines()
		if len(leaked) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak detected after Node.Stop:\n%s", strings.Join(leaked, "\n\n"))
		}
		runtime.GC()
		time.Sleep(50 * time.Millisecond)
	}
}

func findLeakedNodeGoroutines() []string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	stacks := strings.Split(string(buf[:n]), "\n\n")

	var leaked []string
	for _, st := range stacks {
		// Ignore the test runner goroutine executing this check.
		if strings.Contains(st, "findLeakedNodeGoroutines") || strings.Contains(st, "TestMilestone6A_EmbeddableNodeLifecycle") {
			continue
		}
		// Flag any lingering goroutine belonging to PeerPolis daemon/pkg/internal subsystems.
		if strings.Contains(st, "github.com/peerpolis/peerpolis/pkg/node") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/control") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/contract") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/data") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/identity") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/search") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/indexer") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/network") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/diag") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/storage") ||
			strings.Contains(st, "github.com/peerpolis/peerpolis/internal/api") {
			leaked = append(leaked, st)
		}
	}
	return leaked
}
