package node

import (
	"bytes"
	"context"
	"crypto/sha256"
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

	"github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func startHermeticM8Node(t *testing.T, cfg Config) (*Node, pbv1.DaemonServiceClient) {
	t.Helper()
	ctx := context.Background()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if cfg.HTTPStreamAddr == "" {
		cfg.HTTPStreamAddr = "127.0.0.1:0"
	}
	if len(cfg.P2PAddrs) == 0 {
		cfg.P2PAddrs = []string{"/ip4/127.0.0.1/tcp/0"}
	}
	if cfg.PrivateDirectAddr == "" {
		cfg.PrivateDirectAddr = "127.0.0.1:0"
	}
	if cfg.PublicListenAddr == "" {
		cfg.PublicListenAddr = "127.0.0.1:0"
	}
	if cfg.Passphrase == "" {
		cfg.Passphrase = "m8-hermetic-test-passphrase"
	}
	cfg.DisableMDNS = true
	cfg.DisableDHT = true
	cfg.DisableNAT = true
	cfg.DisablePublicBTNetwork = true
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	n, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("node.New(%s): %v", cfg.DeviceName, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(%s): %v", cfg.DeviceName, err)
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("grpc.NewClient(%s): %v", cfg.DeviceName, err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
	})
	return n, pbv1.NewDaemonServiceClient(conn)
}

func sha256File(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %q: %v", path, err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// TestMilestone8_DiskCorruptionAuditAndSelfHeal proves Integration Test B:
// Peer A shares a multi-block file into a private group with proactive pool seeding;
// Peer B pools it into storage/group_pool/; bytes are corrupted directly on Peer B's disk;
// RunIntegrityAudit detects the BEP 52 Merkle hash mismatch, repairs the file from Peer A,
// and restores an exact SHA-256 match with the original manifest.
func TestMilestone8_DiskCorruptionAuditAndSelfHeal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	nodeA, clientA := startHermeticM8Node(t, Config{DeviceName: "m8-seeder-a"})
	var logBuf bytes.Buffer
	nodeB, clientB := startHermeticM8Node(t, Config{
		DeviceName:     "m8-pool-b",
		DisableGCGrace: true,
		Logger:         slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	t.Cleanup(func() {
		if t.Failed() && logBuf.Len() > 0 {
			t.Logf("nodeB warn logs:\n%s", logBuf.String())
		}
	})

	// 1. Peer A creates a private group and publishes a contract enabling proactive pool seeding.
	createResp, err := clientA.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name:              "m8-audit-heal-group",
		Tier:              pbv1.GroupTier_GROUP_TIER_PRIVATE,
		LocalPoolCapBytes: 10 << 20,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := createResp.GetGroup().GetGroupId()

	if _, err := nodeA.groupMgr.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                2,
		AllowProactivePush:     true,
		ProactiveSeedTarget:    1,
		MaxProactivePushBytes:  10 << 20,
		TargetRedundancyFactor: 2,
		RedundancyWindowHours:  1,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate: %v", err)
	}

	inviteResp, err := clientA.CreateInvite(ctx, &pbv1.CreateInviteRequest{
		GroupId:    groupID,
		TtlSeconds: 3600,
	})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	// 2. Peer B joins the group, sets its pool cap, and connects to Peer A.
	if _, err := clientB.JoinGroup(ctx, &pbv1.JoinGroupRequest{
		InviteToken: inviteResp.GetInviteToken(),
	}); err != nil {
		t.Fatalf("Peer B JoinGroup: %v", err)
	}
	if _, err := clientB.SetGroupPoolCap(ctx, &pbv1.SetGroupPoolCapRequest{
		GroupId:           groupID,
		LocalPoolCapBytes: 10 << 20,
	}); err != nil {
		t.Fatalf("Peer B SetGroupPoolCap: %v", err)
	}

	if _, err := nodeB.host.ConnectMultiaddr(ctx, nodeA.host.FullAddrs()[0]); err != nil {
		t.Fatalf("ConnectMultiaddr B->A: %v", err)
	}

	// Wait for mutual group membership visibility and contract v2 replication on Peer B.
	waitUntil(t, 10*time.Second, "Peer A & B see 2 online users and contract v2", func() bool {
		usersA, errA := nodeA.groupMgr.OnlineGroupUsers(ctx, groupID)
		usersB, errB := nodeB.groupMgr.OnlineGroupUsers(ctx, groupID)
		if errA != nil || errB != nil || len(usersA) != 2 || len(usersB) != 2 {
			return false
		}
		c, cerr := nodeB.repo.GetActiveGroupContract(ctx, groupID)
		return cerr == nil && c != nil && c.AllowProactivePush && c.ProactiveSeedTarget >= 1
	})

	// 3. Peer A shares a deterministic 96 KiB (6 × 16 KiB BEP 52 blocks) file with RequestProactiveSeed=true.
	payload := make([]byte, 96*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	shareFile := filepath.Join(t.TempDir(), "master-track.bin")
	if err := os.WriteFile(shareFile, payload, 0o600); err != nil {
		t.Fatalf("write shareFile: %v", err)
	}
	origHash := sha256File(t, shareFile)

	shareResp, err := clientA.AddShare(ctx, &pbv1.AddShareRequest{
		GroupId:              groupID,
		LocalPath:            shareFile,
		Title:                "master-track",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true,
	})
	if err != nil {
		t.Fatalf("Peer A AddShare: %v", err)
	}
	manifest := shareResp.GetManifest()
	if manifest == nil || len(manifest.GetFiles()) != 1 {
		t.Fatalf("expected 1 file in manifest, got %+v", manifest)
	}

	// Ensure PrivatePEX reaches Peer B quickly even if GossipSub mesh is just finishing graft.
	_ = nodeA.groupMgr.PublishPrivatePEX(ctx, groupID, manifest.GetInfoHashV2(), nodeA.authTransport.DirectAddrs(), true)

	// 4. Wait until Peer B holds the pooled lease and intact on-disk copy.
	var pooledPath string
	waitUntil(t, 15*time.Second, "Peer B caches file in group_pool", func() bool {
		resp, lerr := clientB.ListPoolLeases(ctx, &pbv1.ListPoolLeasesRequest{
			GroupId:   groupID,
			LeaseType: -1,
		})
		if lerr != nil || len(resp.GetLeases()) == 0 {
			// Periodically re-announce PEX while waiting so test stays fast & deterministic.
			_ = nodeA.groupMgr.PublishPrivatePEX(ctx, groupID, manifest.GetInfoHashV2(), nodeA.authTransport.DirectAddrs(), true)
			return false
		}
		candidate := resp.GetLeases()[0].GetLocalDiskPath()
		info, serr := os.Stat(candidate)
		if serr != nil || info.Size() != int64(len(payload)) {
			return false
		}
		pooledPath = candidate
		return true
	})

	if got := sha256File(t, pooledPath); got != origHash {
		t.Fatalf("initial pooled SHA-256 = %s, want %s", got, origHash)
	}

	// 5. Corrupt bytes directly in Peer B's on-disk group_pool copy across two distinct 16 KiB blocks.
	corrupted, err := os.ReadFile(pooledPath)
	if err != nil {
		t.Fatalf("read pooled file for corruption: %v", err)
	}
	corrupted[128] ^= 0xff
	corrupted[40*1024] ^= 0xaa
	if err := os.WriteFile(pooledPath, corrupted, 0o600); err != nil {
		t.Fatalf("write corrupted pooled file: %v", err)
	}
	if got := sha256File(t, pooledPath); got == origHash {
		t.Fatal("expected disk corruption to alter pooled file SHA-256")
	}

	// Re-announce Peer A's seeder endpoint right before repair so Peer B has fresh peer info.
	_ = nodeA.groupMgr.PublishPrivatePEX(ctx, groupID, manifest.GetInfoHashV2(), nodeA.authTransport.DirectAddrs(), true)

	// 6. Invoke RunIntegrityAudit on Peer B over gRPC with self-heal enabled (SkipRepair=false).
	auditResp, err := clientB.RunIntegrityAudit(ctx, &pbv1.RunIntegrityAuditRequest{
		GroupId:    groupID,
		SkipRepair: false,
	})
	if err != nil {
		t.Fatalf("RunIntegrityAudit: %v", err)
	}
	if auditResp.GetFilesChecked() < 1 {
		t.Fatalf("FilesChecked = %d, want >= 1", auditResp.GetFilesChecked())
	}
	if auditResp.GetCorruptedChunks() < 1 {
		t.Fatalf("CorruptedChunks = %d, want >= 1", auditResp.GetCorruptedChunks())
	}
	if auditResp.GetRepairedChunks() < 1 {
		t.Fatalf("RepairedChunks = %d, want >= 1", auditResp.GetRepairedChunks())
	}
	if auditResp.GetUnrepairableChunks() != 0 {
		t.Fatalf("UnrepairableChunks = %d, want 0", auditResp.GetUnrepairableChunks())
	}

	// 7. Verify Peer B's repaired on-disk copy matches Peer A's original file SHA-256 byte-for-byte.
	if got := sha256File(t, pooledPath); got != origHash {
		t.Fatalf("repaired pooled file SHA-256 = %s, want %s", got, origHash)
	}

	// 8. Verify a second RunIntegrityAudit confirms clean storage (zero corrupted chunks).
	verifyResp, err := clientB.RunIntegrityAudit(ctx, &pbv1.RunIntegrityAuditRequest{
		GroupId:    groupID,
		SkipRepair: true,
	})
	if err != nil {
		t.Fatalf("second RunIntegrityAudit: %v", err)
	}
	if verifyResp.GetCorruptedChunks() != 0 {
		t.Fatalf("post-repair CorruptedChunks = %d, want 0", verifyResp.GetCorruptedChunks())
	}

	// 9. Verify GetDiagnostics reflects audit telemetry persisted in SQLite.
	diagResp, err := clientB.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics: %v", err)
	}
	if diagResp.GetLastAuditAt() <= 0 {
		t.Fatalf("LastAuditAt = %d, want > 0", diagResp.GetLastAuditAt())
	}
	if diagResp.GetGroupPoolBytes() < uint64(len(payload)) {
		t.Fatalf("GroupPoolBytes = %d, want >= %d", diagResp.GetGroupPoolBytes(), len(payload))
	}
}

// TestMilestone8_HeadlessSeedboxDiagnosticsAndCleanShutdown proves Integration Test C:
// Starts a pkg/node.Node in HeadlessSeedbox mode with loopback /metrics enabled, exercises
// GetDiagnostics, SetBandwidthPolicy (including reciprocity floor rejection), RunStorageGC,
// RunIntegrityAudit, scrapes /metrics, and verifies clean Stop with zero goroutine leaks.
func TestMilestone8_HeadlessSeedboxDiagnosticsAndCleanShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Let any prior test goroutines settle before running leak check at the end.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)

	dataDir := t.TempDir()
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	n, err := New(ctx, Config{
		DataDir:                dataDir,
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             "m8-seedbox",
		Passphrase:             "m8-seedbox-passphrase",
		HeadlessSeedbox:        true,
		MetricsAddr:            "127.0.0.1:0",
		DisableGCGrace:         true,
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 discardLogger,
	})
	if err != nil {
		t.Fatalf("node.New(seedbox): %v", err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(seedbox): %v", err)
	}

	if n.MetricsAddr() == "" || !strings.HasPrefix(n.MetricsURL(), "http://127.0.0.1:") {
		_ = n.Stop(ctx)
		t.Fatalf("expected bound loopback MetricsAddr/URL, got addr=%q url=%q", n.MetricsAddr(), n.MetricsURL())
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("grpc.NewClient: %v", err)
	}
	client := pbv1.NewDaemonServiceClient(conn)

	// 1. Verify SetBandwidthPolicy rejects below-floor non-zero upload cap (reciprocity invariant).
	_, err = client.SetBandwidthPolicy(ctx, &pbv1.SetBandwidthPolicyRequest{
		Policy: &pbv1.BandwidthPolicy{
			UploadBps:   network.MinUploadCapBytesPerSec - 1,
			DownloadBps: 512 * 1024,
		},
	})
	if err == nil || status.Code(err) != codes.InvalidArgument {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("expected InvalidArgument for below-floor upload cap, got err=%v", err)
	}

	// 2. Configure a valid policy with global caps + overnight schedule and verify persistence via GetBandwidthPolicy.
	setResp, err := client.SetBandwidthPolicy(ctx, &pbv1.SetBandwidthPolicyRequest{
		Policy: &pbv1.BandwidthPolicy{
			UploadBps:   256 * 1024,
			DownloadBps: 1024 * 1024,
			Schedules: []*pbv1.BandwidthWindow{
				{
					DaysOfWeek:  []uint32{0, 1, 2, 3, 4, 5, 6},
					StartMinute: 23 * 60,
					EndMinute:   6 * 60,
					UseUtc:      true,
					UploadBps:   0, // unlimited overnight
					DownloadBps: 0,
					Label:       "overnight-seed",
				},
			},
		},
	})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("SetBandwidthPolicy: %v", err)
	}
	if setResp.GetPolicy().GetUploadBps() != 256*1024 || len(setResp.GetPolicy().GetSchedules()) != 1 {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("unexpected SetBandwidthPolicy response: %+v", setResp.GetPolicy())
	}

	getPolResp, err := client.GetBandwidthPolicy(ctx, &pbv1.GetBandwidthPolicyRequest{})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("GetBandwidthPolicy: %v", err)
	}
	if getPolResp.GetPolicy().GetUploadBps() != 256*1024 || getPolResp.GetPolicy().GetDownloadBps() != 1024*1024 {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("GetBandwidthPolicy mismatch: %+v", getPolResp.GetPolicy())
	}

	// 3. Seed an unreferenced orphan file in storage/group_pool and verify dry-run + live RunStorageGC.
	orphanDir := filepath.Join(dataDir, "storage", "group_pool", "proactive", "orphan-group", "deadbeef")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("mkdir orphanDir: %v", err)
	}
	orphanFile := filepath.Join(orphanDir, "stale.bin")
	orphanData := bytes.Repeat([]byte("ORPHAN"), 2048)
	if err := os.WriteFile(orphanFile, orphanData, 0o600); err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("write orphanFile: %v", err)
	}

	dryGC, err := client.RunStorageGC(ctx, &pbv1.RunStorageGCRequest{DryRun: true})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("RunStorageGC(dry_run): %v", err)
	}
	if dryGC.GetReclaimedFiles() != 1 || dryGC.GetReclaimedBytes() != uint64(len(orphanData)) {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("dry-run GC = files=%d bytes=%d, want 1 / %d", dryGC.GetReclaimedFiles(), dryGC.GetReclaimedBytes(), len(orphanData))
	}
	if _, err := os.Stat(orphanFile); err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("dry-run GC must not delete orphan file: %v", err)
	}

	liveGC, err := client.RunStorageGC(ctx, &pbv1.RunStorageGCRequest{DryRun: false})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("RunStorageGC(live): %v", err)
	}
	if liveGC.GetReclaimedFiles() != 1 || liveGC.GetReclaimedBytes() != uint64(len(orphanData)) {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("live GC = files=%d bytes=%d, want 1 / %d", liveGC.GetReclaimedFiles(), liveGC.GetReclaimedBytes(), len(orphanData))
	}
	if _, err := os.Stat(orphanFile); !os.IsNotExist(err) {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("expected orphanFile to be removed by live GC, stat err=%v", err)
	}

	// 4. Invoke RunIntegrityAudit and GetDiagnostics over gRPC.
	auditResp, err := client.RunIntegrityAudit(ctx, &pbv1.RunIntegrityAuditRequest{})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("RunIntegrityAudit: %v", err)
	}
	if auditResp.GetCompletedAt() <= 0 || auditResp.GetCorruptedChunks() != 0 {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("unexpected RunIntegrityAudit response: %+v", auditResp)
	}

	diagResp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("GetDiagnostics: %v", err)
	}
	if !diagResp.GetHeadlessSeedbox() {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatal("expected GetDiagnostics.HeadlessSeedbox == true")
	}
	if diagResp.GetMetricsAddr() != n.MetricsAddr() {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("GetDiagnostics.MetricsAddr = %q, want %q", diagResp.GetMetricsAddr(), n.MetricsAddr())
	}
	if diagResp.GetLastGcAt() <= 0 || diagResp.GetLastGcReclaimedBytes() != uint64(len(orphanData)) {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("unexpected GC diagnostics: at=%d reclaimed=%d", diagResp.GetLastGcAt(), diagResp.GetLastGcReclaimedBytes())
	}
	if diagResp.GetLastAuditAt() <= 0 {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("expected LastAuditAt > 0, got %d", diagResp.GetLastAuditAt())
	}
	if diagResp.GetBandwidthPolicy() == nil || diagResp.GetBandwidthPolicy().GetUploadBps() != 256*1024 {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("unexpected diagnostics bandwidth policy: %+v", diagResp.GetBandwidthPolicy())
	}

	// 5. Scrape loopback /metrics endpoint and verify Prometheus exposition output.
	httpTransport := &http.Transport{DisableKeepAlives: true}
	httpClient := &http.Client{Transport: httpTransport, Timeout: 5 * time.Second}
	resp, err := httpClient.Get(n.MetricsURL())
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("GET %s: %v", n.MetricsURL(), err)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	httpTransport.CloseIdleConnections()
	if err != nil {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("read /metrics body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		_ = n.Stop(ctx)
		t.Fatalf("/metrics status = %d, want 200", resp.StatusCode)
	}
	metricsText := string(bodyBytes)
	for _, want := range []string{
		"peerpolis_headless_seedbox 1",
		"peerpolis_bandwidth_cap_upload_bps ",
		"peerpolis_storage_gc_last_reclaimed_bytes ",
		"peerpolis_storage_audit_last_timestamp_seconds ",
	} {
		if !strings.Contains(metricsText, want) {
			_ = conn.Close()
			_ = n.Stop(ctx)
			t.Fatalf("/metrics missing %q:\n%s", want, metricsText)
		}
	}

	// 6. Close gRPC client, cleanly stop Node, and verify zero leaked PeerPolis goroutines.
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("node.Stop: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		leaked := findLeakedNodeGoroutines()
		if len(leaked) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak detected after M8 HeadlessSeedbox Node.Stop:\n%s", strings.Join(leaked, "\n\n"))
		}
		runtime.GC()
		time.Sleep(50 * time.Millisecond)
	}
}
