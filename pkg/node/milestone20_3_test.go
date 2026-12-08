package node

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func buildNodeFakeYtDlp(t *testing.T) string {
	t.Helper()
	binName := "yt-dlp"
	if runtime.GOOS == "windows" {
		binName = "yt-dlp.exe"
	}
	dest := filepath.Join(t.TempDir(), binName)
	cmd := exec.Command("go", "build", "-o", dest, "../../internal/youtubesource/testdata/fakeytdlp")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake yt-dlp: %v\n%s", err, string(out))
	}
	return dest
}

func TestMilestone20_3_YouTubeDownloadIngestAndReferenceLeaseParity(t *testing.T) {
	fakeBin := buildNodeFakeYtDlp(t)
	nodeA := newM16Node(t, func(cfg *Config) {
		cfg.PortMapping = "off"
	})
	nodeB := newM16Node(t, func(cfg *Config) {
		cfg.PortMapping = "off"
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clientA := m161NodeClient(t, nodeA)
	clientB := m161NodeClient(t, nodeB)

	// 1. Enable YouTube on Node A via RPC.
	cfgResp, err := clientA.GetYouTubeConfig(ctx, &pbv1.GetYouTubeConfigRequest{})
	if err != nil {
		t.Fatalf("GetYouTubeConfig: %v", err)
	}
	ytCfg := cfgResp.GetConfig()
	ytCfg.Enabled = true
	ytCfg.BinaryPath = fakeBin
	ytCfg.AllowSystemPath = false
	ytCfg.AllowRemux = false
	if _, err := clientA.SetYouTubeConfig(ctx, &pbv1.SetYouTubeConfigRequest{Config: ytCfg}); err != nil {
		t.Fatalf("SetYouTubeConfig: %v", err)
	}

	probe, err := clientA.ProbeYouTube(ctx, &pbv1.ProbeYouTubeRequest{})
	if err != nil || probe.GetState() != pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_READY {
		t.Fatalf("ProbeYouTube: err=%v probe=%+v", err, probe)
	}

	// 2. Node A downloads track -> canonical library with BEP 52 pieces_root + deliberate pin.
	dlResp, err := clientA.StartYouTubeDownload(ctx, &pbv1.StartYouTubeDownloadRequest{
		VideoId: "dQw4w9WgXcQ",
		PinKind: "deliberate",
		Seed:    true,
	})
	if err != nil {
		t.Fatalf("StartYouTubeDownload: %v", err)
	}

	var jobResp *pbv1.GetYouTubeJobResponse
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		jobResp, err = clientA.GetYouTubeJob(ctx, &pbv1.GetYouTubeJobRequest{JobId: dlResp.GetJobId()})
		if err == nil && jobResp.GetJob().GetState() == pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if jobResp == nil || jobResp.GetJob().GetState() != pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_READY || len(jobResp.GetFiles()) != 1 {
		t.Fatalf("YouTube job did not complete cleanly: %+v", jobResp)
	}
	jf := jobResp.GetFiles()[0]
	if jf.GetContentId() == "" || jf.GetAbsPath() == "" || jf.GetPinId() == "" {
		t.Fatalf("expected library fields populated, got %+v", jf)
	}

	// Verify canonical library item has origin=youtube_music and valid 32-byte BEP 52 pieces_root.
	resolved, err := clientA.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{
		Key: &pbv1.LibraryKey{ContentId: jf.GetContentId()},
	})
	if err != nil || !resolved.GetFound() {
		t.Fatalf("ResolveLibraryPath: err=%v resp=%+v", err, resolved)
	}
	if resolved.GetItem().GetOrigin() != string(library.OriginYouTubeMusic) || len(resolved.GetItem().GetPiecesRoot()) != 32 {
		t.Fatalf("unexpected library item: %+v", resolved.GetItem())
	}

	// 3. Node B shares identical bytes in a group Node A joined with proactive pool cap;
	// Node A's contract engine must attach a mode='reference' lease in place (zero duplicate copy).
	grp, err := clientB.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name:                   "Music Collective",
		Tier:                   pbv1.GroupTier_GROUP_TIER_PRIVATE,
		LocalPoolCapBytes:      1 << 30,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	gid := grp.GetGroup().GetGroupId()
	if _, err := nodeB.groupMgr.PublishContractUpdate(ctx, gid, &pbv1.GroupContract{
		Version:                2,
		AllowProactivePush:     true,
		ProactiveSeedTarget:    1,
		MaxProactivePushBytes:  10 << 20,
		TargetRedundancyFactor: 1,
		RedundancyWindowHours:  1,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate: %v", err)
	}
	inv, err := clientB.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: gid, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := clientA.JoinGroup(ctx, &pbv1.JoinGroupRequest{
		InviteToken:    inv.GetInviteToken(),
		BootstrapAddrs: nodeB.P2PAddrs(),
	}); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}
	if _, err := clientA.SetGroupPoolCap(ctx, &pbv1.SetGroupPoolCapRequest{
		GroupId:           gid,
		LocalPoolCapBytes: 1 << 30,
	}); err != nil {
		t.Fatalf("SetGroupPoolCap A: %v", err)
	}
	if _, err := nodeA.host.ConnectMultiaddr(ctx, nodeB.P2PAddrs()[0]); err != nil {
		t.Fatalf("connect A->B: %v", err)
	}
	onlineDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(onlineDeadline) {
		_ = nodeA.groupMgr.SyncGroupWithPeer(ctx, gid, nodeB.host.PeerID())
		_ = nodeB.groupMgr.SyncGroupWithPeer(ctx, gid, nodeA.host.PeerID())
		if users, uerr := nodeB.groupMgr.OnlineGroupUsers(ctx, gid); uerr == nil && len(users) >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	rawBytes, err := os.ReadFile(jf.GetAbsPath())
	if err != nil {
		t.Fatalf("read Node A canonical file: %v", err)
	}
	shareDir := filepath.Join(t.TempDir(), "share")
	if err := os.MkdirAll(shareDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(shareDir, "track.m4a"), rawBytes, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := clientB.AddShareMount(ctx, &pbv1.AddShareRequest{
		GroupId:              gid,
		LocalPath:            shareDir,
		Title:                "Midnight Echoes",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true,
	}); err != nil {
		t.Fatalf("AddShareMount: %v", err)
	}

	// Sync group DAG on Node A and wait for in-place reference lease creation.
	syncDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(syncDeadline) {
		_ = nodeA.groupMgr.SyncGroupWithPeer(ctx, gid, nodeB.host.PeerID())
		stats, serr := clientA.GetLibraryStats(ctx, &pbv1.GetLibraryStatsRequest{})
		if serr == nil && stats.GetReferenceLeases() > 0 {
			if stats.GetItems() != 1 {
				t.Fatalf("expected 1 canonical library item on Node A, got %d", stats.GetItems())
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	stats, _ := clientA.GetLibraryStats(ctx, &pbv1.GetLibraryStatsRequest{})
	t.Fatalf("timed out waiting for in-place reference lease on Node A (stats=%+v)", stats)
}
