package youtubesource

import (
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
)

// UI playback fix: a transient probe failure must not disable YouTube Music for
// the full success TTL, and the snapshot must be fresh until the short TTL ends.
func TestProbeFailureUsesShortCacheTTL(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	m := &BinaryManager{now: func() time.Time { return now }}
	failed := Capability{State: CapabilityInvalidBinary, Enabled: true, Message: "yt-dlp version probe failed: signal: killed"}
	m.mu.Lock()
	m.cached = &failed
	m.cachedAt = now
	m.cacheTTL = probeFailureCacheTTL
	m.mu.Unlock()

	if _, ok := m.freshCached(config.YouTubeConfig{Enabled: true}); !ok {
		t.Fatal("failure snapshot should be fresh immediately")
	}
	now = now.Add(probeFailureCacheTTL + time.Second)
	if _, ok := m.freshCached(config.YouTubeConfig{Enabled: true}); ok {
		t.Fatal("failure snapshot outlived the short TTL")
	}
}
