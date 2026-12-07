package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM194NodeDiagnosticsAndMetricsEndToEnd(t *testing.T) {
	n := newM16Node(t, func(cfg *Config) {
		cfg.PortMapping = "off"
		cfg.MetricsAddr = "127.0.0.1:0"
	})
	if n.MetricsAddr() == "" {
		t.Fatal("expected loopback metrics server started")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client := m161NodeClient(t, n)

	// 1. Update library policy live (100-byte unified budget, max_file=80).
	if _, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
		Policy: &pbv1.LibraryPromotionPolicy{
			AutoPromote:               true,
			AutoPromoteOrigins:        []string{"debrid", "external"},
			AutoPromoteMaxFileBytes:   80,
			AutoPromoteMaxAlbumBytes:  100,
			AutoPromoteMaxTotalBytes:  100,
			AutoPromoteMinFreeBytes:   1,
			AutoPromoteMinFreePercent: 1,
			AutoPromotePinKind:        "auto_cache",
		},
	}); err != nil {
		t.Fatalf("SetLibraryConfig: %v", err)
	}

	// 2. Promote one 60-byte fill -> imported.
	p1 := bytes.Repeat([]byte("M"), 60)
	s1 := filepath.Join(t.TempDir(), "f1.bin")
	if err := os.WriteFile(s1, p1, 0o640); err != nil {
		t.Fatalf("write f1: %v", err)
	}
	root1 := sha256.Sum256([]byte("m194-root-1"))
	hash1 := sha256.Sum256([]byte("m194-hash-1"))
	res1 := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m194-t1",
		Origin:      library.OriginDebrid,
		StagingPath: s1,
		RelPath:     "01 - Promoted.flac",
		TorrentName: "M194 Album",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(p1)),
		PiecesRoot:  root1[:],
		InfoHashV2:  hash1[:],
		ReleaseKey:  "m194-r1",
	})
	if res1.Status != "imported" {
		t.Fatalf("first promote = %+v", res1)
	}

	// 3. Skip one fill over file_cap (90 > 80).
	pBig := bytes.Repeat([]byte("B"), 90)
	sBig := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(sBig, pBig, 0o640); err != nil {
		t.Fatalf("write big: %v", err)
	}
	rootBig := sha256.Sum256([]byte("m194-root-big"))
	hashBig := sha256.Sum256([]byte("m194-hash-big"))
	resBig := n.swarmEngine.PromoteVerifiedFill(ctx, data.FillPromotionCandidate{
		TransferID:  "m194-tbig",
		Origin:      library.OriginDebrid,
		StagingPath: sBig,
		RelPath:     "02 - TooBig.flac",
		TorrentName: "M194 Big",
		MIME:        "audio/flac",
		SizeBytes:   int64(len(pBig)),
		PiecesRoot:  rootBig[:],
		InfoHashV2:  hashBig[:],
		ReleaseKey:  "m194-rbig",
	})
	if resBig.Status != "skipped" || resBig.Reason != "file_cap" {
		t.Fatalf("big skip = %+v", resBig)
	}

	// 4. Trigger a real pre-flight dedupe hit via LibraryFillLookup using verified BEP 52 metainfo.
	var metaInfoRoot [32]byte
	it, err := n.library.Store().GetItemByContentID(ctx, res1.ContentID)
	if err != nil {
		t.Fatalf("GetItemByContentID: %v", err)
	}
	copy(metaInfoRoot[:], it.PiecesRoot)
	infoMap := map[string]any{
		"name":         "M194 Album",
		"piece length": int64(16384),
		"meta version": int64(2),
		"file tree": map[string]any{
			"01 - Promoted.flac": map[string]any{
				"": map[string]any{
					"length":      int64(len(p1)),
					"pieces root": string(metaInfoRoot[:]),
				},
			},
		},
	}
	infoBytes, err := bencode.Marshal(infoMap)
	if err != nil {
		t.Fatalf("marshal info: %v", err)
	}
	miBytes, err := bencode.Marshal(metainfo.MetaInfo{InfoBytes: infoBytes})
	if err != nil {
		t.Fatalf("marshal metainfo: %v", err)
	}
	v2Sum := sha256.Sum256(infoBytes)
	cid, hit := n.swarmEngine.LibraryFillLookup(ctx, hex.EncodeToString(v2Sum[:]), 0, miBytes)
	if !hit || cid != res1.ContentID {
		t.Fatalf("LibraryFillLookup = %q/%t, want %q/true", cid, hit, res1.ContentID)
	}

	// 5. Verify GetDiagnostics reflects live policy, counters, and persisted library stats.
	diagResp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics: %v", err)
	}
	lp := diagResp.GetLibraryPromotion()
	if lp == nil {
		t.Fatal("GetDiagnosticsResponse.library_promotion is nil")
	}
	if !lp.GetAutoPromote() || lp.GetAutoPromoteMaxTotalBytes() != 100 || lp.GetAutoPromoteMaxFileBytes() != 80 {
		t.Fatalf("effective policy mismatch: %+v", lp)
	}
	if lp.GetPromotedItemsTotal() != 1 || lp.GetPromotedBytesTotal() != 60 {
		t.Fatalf("promoted counters = %d/%d, want 1/60", lp.GetPromotedItemsTotal(), lp.GetPromotedBytesTotal())
	}
	if lp.GetSkippedItemsTotal() != 1 || lp.GetPreflightDedupeHitsTotal() != 1 || lp.GetPreflightDedupeBytesTotal() != 60 {
		t.Fatalf("skip/preflight counters = %+v", lp)
	}
	if lp.GetLibraryItems() != 1 || lp.GetLibraryBytes() != 60 || lp.GetLibraryAutoCachePins() != 1 {
		t.Fatalf("persisted stats = %+v", lp)
	}

	// 6. Scrape loopback /metrics and verify Prometheus exposition matches.
	httpClient := &http.Client{Timeout: 5 * time.Second}
	resp, err := httpClient.Get("http://" + n.MetricsAddr() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	bodyBytes, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics status = %d", resp.StatusCode)
	}
	body := string(bodyBytes)
	for _, want := range []string{
		"peerpolis_library_auto_promote 1",
		"peerpolis_library_auto_cache_budget_bytes 100",
		"peerpolis_library_items 1",
		"peerpolis_library_bytes 60",
		"peerpolis_library_auto_cache_pins 1",
		`peerpolis_library_fill_promotions_total{status="imported"} 1`,
		`peerpolis_library_fill_promotions_total{status="skipped"} 1`,
		"peerpolis_library_fill_promoted_bytes_total 60",
		`peerpolis_library_fill_promotion_skips_total{reason="file_cap"} 1`,
		"peerpolis_library_preflight_dedupe_hits_total 1",
		"peerpolis_library_preflight_dedupe_bytes_total 60",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, body)
		}
	}
}
