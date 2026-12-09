package diag

import (
	"strings"
	"testing"
)

// Core M28.1: Prometheus exposes the Debrid spill contribution separately, so an
// operator can tell sparse spill bytes from ordinary stream-cache bytes.
func TestM28_1MetricsExposeDebridSpillBreakdown(t *testing.T) {
	out := RenderNodeMetrics(&DiagnosticsSnapshot{
		StreamCacheBytes: 1000,
		DebridSpillBytes: 250,
	})
	if !strings.Contains(out, "peerpolis_storage_stream_cache_bytes 1000") {
		t.Fatalf("stream cache gauge missing:\n%s", out)
	}
	if !strings.Contains(out, "peerpolis_storage_debrid_spill_bytes 250") {
		t.Fatalf("debrid spill gauge missing:\n%s", out)
	}
	if !strings.Contains(out, "# TYPE peerpolis_storage_debrid_spill_bytes gauge") {
		t.Fatalf("debrid spill gauge type missing")
	}
}
