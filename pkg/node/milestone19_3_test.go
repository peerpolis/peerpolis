package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anacrolix/torrent/merkle"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func nodeTestAudioPayload(seed string, n int) ([]byte, []byte) {
	payload := bytes.Repeat([]byte(seed), n)
	if len(payload) >= 4 {
		copy(payload[:4], "fLaC")
	}
	h := merkle.NewHash()
	_, _ = h.Write(payload)
	return payload, append([]byte(nil), h.Sum(nil)...)
}

func TestM193NodeUnifiedAutoCacheBudgetAndLivePolicy(t *testing.T) {
	n := newM16Node(t, func(cfg *Config) {
		cfg.PortMapping = "off"
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client := m161NodeClient(t, n)

	// Configure archive via RPC (auto_cache enabled, small album cap).
	archProto, err := client.GetArchiveConfig(ctx, &pbv1.GetArchiveConfigRequest{})
	if err != nil {
		t.Fatalf("GetArchiveConfig: %v", err)
	}
	aReq := archProto.GetConfig()
	aReq.Enabled = true
	aReq.DefaultTransport = "http_file"
	aReq.AutoCacheEnabled = true
	aReq.AutoCacheMaxAlbumBytes = 100
	if _, err := client.SetArchiveConfig(ctx, &pbv1.SetArchiveConfigRequest{Config: aReq}); err != nil {
		t.Fatalf("SetArchiveConfig: %v", err)
	}

	// 1. Update library policy live to a 100-byte unified auto_cache budget.
	setResp, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   100,
			AutoPromoteMaxAlbumBytes:  100,
			AutoPromoteMaxTotalBytes:  100,
			AutoPromoteMinFreeBytes:   1,
			AutoPromoteMinFreePercent: 1,
			AutoPromotePinKind:        "auto_cache",
		},
	})
	if err != nil {
		t.Fatalf("SetLibraryConfig: %v", err)
	}
	if setResp.GetConfig().GetPolicyRestartRequired() {
		t.Fatal("expected policy_restart_required=false on live node")
	}
	if setResp.GetConfig().GetAutoCacheMaxTotalBytes() != 100 || setResp.GetConfig().GetAutoCacheBudgetAuthority() != "library" {
		t.Fatalf("unexpected library response: %+v", setResp.GetConfig())
	}

	// GetArchiveConfig and n.archive.Config() must immediately report the 100-byte unified budget.
	gotArch, err := client.GetArchiveConfig(ctx, &pbv1.GetArchiveConfigRequest{})
	if err != nil {
		t.Fatalf("GetArchiveConfig after SetLibraryConfig: %v", err)
	}
	if gotArch.GetConfig().GetAutoCacheMaxTotalBytes() != 100 {
		t.Fatalf("archive auto_cache_max_total_bytes = %d, want 100", gotArch.GetConfig().GetAutoCacheMaxTotalBytes())
	}
	if n.archive.Config().AutoCacheMaxTotalBytes != 100 {
		t.Fatalf("node archive.Config().AutoCacheMaxTotalBytes = %d, want 100", n.archive.Config().AutoCacheMaxTotalBytes)
	}

	// 2. Promote one 60-byte fill via SwarmEngine under the 100-byte budget.
	p1, root1 := nodeTestAudioPayload("1", 60)
	stage1 := filepath.Join(t.TempDir(), "fill1.bin")
	if err := os.WriteFile(stage1, p1, 0o640); err != nil {
		t.Fatalf("write fill1: %v", err)
	}
	hash1 := sha256.Sum256([]byte("m193-hash-1"))
	res1 := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m193-t1",
		Origin:      library.OriginDebrid,
		StagingPath: stage1,
		RelPath:     "01 - Track One.flac",
		TorrentName: "M193 Fill 1",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(p1)),
		PiecesRoot:  root1,
		InfoHashV2:  hash1[:],
		ReleaseKey:  "m193-r1",
	})
	if res1.Status != "imported" {
		t.Fatalf("first fill promote = %+v", res1)
	}

	// 3. Promote a second 60-byte fill: must evict the first under the 100-byte unified limit.
	p2, root2 := nodeTestAudioPayload("2", 60)
	stage2 := filepath.Join(t.TempDir(), "fill2.bin")
	if err := os.WriteFile(stage2, p2, 0o640); err != nil {
		t.Fatalf("write fill2: %v", err)
	}
	hash2 := sha256.Sum256([]byte("m193-hash-2"))
	res2 := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m193-t2",
		Origin:      library.OriginDebrid,
		StagingPath: stage2,
		RelPath:     "02 - Track Two.flac",
		TorrentName: "M193 Fill 2",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(p2)),
		PiecesRoot:  root2,
		InfoHashV2:  hash2[:],
		ReleaseKey:  "m193-r2",
	})
	if res2.Status != "imported" {
		t.Fatalf("second fill promote = %+v", res2)
	}
	if _, _, ok, _ := n.library.Resolve(ctx, library.Key{ContentID: res1.ContentID}); ok {
		t.Fatal("expected first fill to be evicted under 100-byte unified cap")
	}

	// 4. Shrink budget to 50 bytes via SetLibraryConfig: both library and archive immediately see 50.
	if _, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   50,
			AutoPromoteMaxAlbumBytes:  50,
			AutoPromoteMaxTotalBytes:  50,
			AutoPromoteMinFreeBytes:   1,
			AutoPromoteMinFreePercent: 1,
			AutoPromotePinKind:        "auto_cache",
		},
	}); err != nil {
		t.Fatalf("shrink budget via SetLibraryConfig: %v", err)
	}
	if got := n.archive.Config().AutoCacheMaxTotalBytes; got != 50 {
		t.Fatalf("node archive.Config().AutoCacheMaxTotalBytes = %d, want 50", got)
	}
	if got := n.effectiveAutoCacheMaxTotalBytes(); got != 50 {
		t.Fatalf("effectiveAutoCacheMaxTotalBytes = %d, want 50", got)
	}

	// 5. Toggling AutoPromote=false via SetLibraryConfig immediately disables SwarmEngine promotion.
	if _, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               false,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   50,
			AutoPromoteMaxAlbumBytes:  50,
			AutoPromoteMaxTotalBytes:  50,
			AutoPromoteMinFreeBytes:   1,
			AutoPromoteMinFreePercent: 1,
			AutoPromotePinKind:        "auto_cache",
		},
	}); err != nil {
		t.Fatalf("disable AutoPromote via SetLibraryConfig: %v", err)
	}
	if n.swarmEngine.PromotionEnabled() {
		t.Fatal("expected SwarmEngine.PromotionEnabled() == false after SetLibraryConfig")
	}
	p3, root3 := nodeTestAudioPayload("3", 20)
	stage3 := filepath.Join(t.TempDir(), "fill3.bin")
	if err := os.WriteFile(stage3, p3, 0o640); err != nil {
		t.Fatalf("write fill3: %v", err)
	}
	hash3 := sha256.Sum256([]byte("m193-hash-3"))
	res3 := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m193-t3",
		Origin:      library.OriginDebrid,
		StagingPath: stage3,
		RelPath:     "03 - Track Three.flac",
		TorrentName: "M193 Fill 3",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(p3)),
		PiecesRoot:  root3,
		InfoHashV2:  hash3[:],
		ReleaseKey:  "m193-r3",
	})
	if res3.Status != "skipped" || res3.Reason != "policy_disabled" {
		t.Fatalf("disabled fill promote = %+v, want skipped/policy_disabled", res3)
	}
}

func TestM193NodeEnablePromotionLiveFromDisabledStartup(t *testing.T) {
	dataDir := t.TempDir()
	cfgPath := filepath.Join(dataDir, "config.toml")
	disabled := config.DefaultLibraryConfig()
	disabled.AutoPromote = false
	if err := config.PatchLibraryConfigFile(cfgPath, disabled); err != nil {
		t.Fatalf("seed disabled library config: %v", err)
	}

	n := newM16Node(t, func(cfg *Config) {
		cfg.DataDir = dataDir
		cfg.PortMapping = "off"
	})
	if n.swarmEngine.PromotionEnabled() {
		t.Fatal("expected PromotionEnabled() == false at startup")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := m161NodeClient(t, n)

	if _, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid"},
			AutoPromoteMaxFileBytes:   128,
			AutoPromoteMaxAlbumBytes:  256,
			AutoPromoteMaxTotalBytes:  512,
			AutoPromoteMinFreeBytes:   1,
			AutoPromoteMinFreePercent: 1,
			AutoPromotePinKind:        "auto_cache",
		},
	}); err != nil {
		t.Fatalf("enable AutoPromote live: %v", err)
	}
	if !n.swarmEngine.PromotionEnabled() {
		t.Fatal("expected PromotionEnabled() == true after SetLibraryConfig")
	}

	payload, root := nodeTestAudioPayload("Z", 32)
	stage := filepath.Join(t.TempDir(), "fill.bin")
	if err := os.WriteFile(stage, payload, 0o640); err != nil {
		t.Fatalf("write fill: %v", err)
	}
	hash := sha256.Sum256([]byte("m193-enable-hash"))
	res := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m193-enable-t1",
		Origin:      library.OriginDebrid,
		StagingPath: stage,
		RelPath:     "01 - Live Enabled.flac",
		TorrentName: "M193 Live Enable",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(payload)),
		PiecesRoot:  root,
		InfoHashV2:  hash[:],
		ReleaseKey:  "m193-enable-r1",
	})
	if res.Status != "imported" {
		t.Fatalf("live-enabled promote = %+v", res)
	}
}
