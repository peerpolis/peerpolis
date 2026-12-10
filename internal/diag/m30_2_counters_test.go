package diag

import (
	"context"
	"testing"
)

type m30AuditLibraryProvider struct {
	snapshot LibraryTelemetrySnapshot
}

func (p m30AuditLibraryProvider) LibraryTelemetry(_ context.Context) (LibraryTelemetrySnapshot, error) {
	return p.snapshot, nil
}

func TestM30AuditDiagnosticsCounters(t *testing.T) {
	ctx := context.Background()
	collector := NewCollector(CollectorConfig{
		Library: m30AuditLibraryProvider{snapshot: LibraryTelemetrySnapshot{
			AuditAvailable:      true,
			AuditAt:             1700000300,
			AuditOrphanFiles:    3,
			AuditOrphanBytes:    4096,
			AuditReclaimedBytes: 2048,
		}},
	})
	snapshot, err := collector.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snapshot.LibraryAuditAt != 1700000300 ||
		snapshot.LibraryAuditOrphanFiles != 3 ||
		snapshot.LibraryAuditOrphanBytes != 4096 ||
		snapshot.LibraryAuditReclaimedBytes != 2048 {
		t.Fatalf("audit snapshot = at=%d orphans=%d orphanBytes=%d reclaimed=%d",
			snapshot.LibraryAuditAt, snapshot.LibraryAuditOrphanFiles,
			snapshot.LibraryAuditOrphanBytes, snapshot.LibraryAuditReclaimedBytes)
	}
	proto := snapshot.ToProto()
	if proto.GetLibraryAuditAt() != 1700000300 ||
		proto.GetLibraryAuditOrphans() != 3 ||
		proto.GetLibraryAuditReclaimedBytes() != 2048 {
		t.Fatalf("proto counters = at=%d orphans=%d reclaimed=%d",
			proto.GetLibraryAuditAt(), proto.GetLibraryAuditOrphans(), proto.GetLibraryAuditReclaimedBytes())
	}

	// Without a library audit provider the counters are zero, never stale.
	empty, err := NewCollector(CollectorConfig{}).Snapshot(ctx)
	if err != nil {
		t.Fatalf("empty Snapshot: %v", err)
	}
	emptyProto := empty.ToProto()
	if emptyProto.GetLibraryAuditAt() != 0 ||
		emptyProto.GetLibraryAuditOrphans() != 0 ||
		emptyProto.GetLibraryAuditReclaimedBytes() != 0 {
		t.Fatalf("empty counters = at=%d orphans=%d reclaimed=%d",
			emptyProto.GetLibraryAuditAt(), emptyProto.GetLibraryAuditOrphans(), emptyProto.GetLibraryAuditReclaimedBytes())
	}
}
