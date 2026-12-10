package api

import (
	"context"
	"errors"
	"testing"

	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type m30AuditRunnerFake struct {
	report library.AuditReport
	err    error
	got    library.AuditOptions
}

func (f *m30AuditRunnerFake) Trigger(_ context.Context, opts library.AuditOptions) (library.AuditReport, error) {
	f.got = opts
	return f.report, f.err
}

func (f *m30AuditRunnerFake) LastAuditState() (storage.LibraryAuditState, bool) {
	return storage.LibraryAuditState{}, false
}

func TestM30AuditLibraryRPCFlagsAndAlreadyRunning(t *testing.T) {
	ctx := context.Background()
	fake := &m30AuditRunnerFake{report: library.AuditReport{
		Fixed: true,
		Staging: storage.AuditReport{
			Fixed: true, ScannedFiles: 5, OrphanFiles: 2, OrphanBytes: 300,
			ReclaimedFiles: 1, ReclaimedBytes: 200, Protected: []string{"storage"},
			Samples: []storage.AuditSample{{OwnerClass: "promotion", Bytes: 100, ModifiedUnix: 1}},
		},
		Scan: library.ScanReport{
			Scanned: 7, Reattached: 1, Missing: 1, Orphans: 2,
			HashedFiles: 3, HashedBytes: 900, Truncated: true,
		},
		Pins:     library.PinAuditReport{Checked: 4, Dangling: 1, Expired: 2, MissingBytes: 1},
		Refs:     library.RefReport{Checked: 6, Drift: 2, Repaired: 2},
		Warnings: []string{"budget_exceeded"},
	}}
	srv := &GRPCServer{storageGC: &storage.StorageGC{}}
	srv.AttachLibraryAuditor(fake)
	resp, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{
		Fix: true, GraceSeconds: 300, Reattach: true, RepairRefs: true,
	})
	if err != nil {
		t.Fatalf("AuditLibrary: %v", err)
	}
	if !fake.got.Fix || !fake.got.Reattach || !fake.got.RepairRefs || fake.got.Grace.Seconds() != 300 {
		t.Fatalf("forwarded options = %+v", fake.got)
	}
	if !resp.GetFixed() || resp.GetScannedFiles() != 5 || resp.GetOrphanFiles() != 2 ||
		resp.GetReattachedItems() != 1 || resp.GetMissingItems() != 1 ||
		resp.GetDanglingPins() != 1 || resp.GetExpiredPins() != 2 ||
		resp.GetRefsChecked() != 6 || resp.GetRefsDrift() != 2 || resp.GetRefsRepaired() != 2 ||
		!resp.GetTruncated() || resp.GetHashedFiles() != 3 || resp.GetHashedBytes() != 900 ||
		resp.GetLibraryScannedFiles() != 7 || resp.GetDuplicateFiles() != 2 ||
		resp.GetMissingBytesPins() != 1 || len(resp.GetWarnings()) != 1 ||
		resp.GetWarnings()[0] != "budget_exceeded" {
		t.Fatalf("response = %+v", resp)
	}
	if len(resp.GetSamples()) != 1 || resp.GetSamples()[0].GetOwnerClass() != "promotion" {
		t.Fatalf("samples = %+v", resp.GetSamples())
	}

	fake.err = library.ErrAuditAlreadyRunning
	if _, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{Fix: true}); status.Code(err) != codes.Aborted {
		t.Fatalf("already_running code = %v, want Aborted", status.Code(err))
	}

	noAuditor := &GRPCServer{storageGC: &storage.StorageGC{}}
	if _, err := noAuditor.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{Reattach: true}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing auditor code = %v, want FailedPrecondition", status.Code(err))
	}
}

func TestM30AuditLibraryStagingFallbackWithoutAuditor(t *testing.T) {
	ctx := context.Background()
	srv := &GRPCServer{storageGC: &storage.StorageGC{}}
	resp, err := srv.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{})
	if err != nil {
		t.Fatalf("staging fallback: %v", err)
	}
	if resp.GetFixed() || resp.GetOrphanFiles() != 0 {
		t.Fatalf("unexpected fallback response: %+v", resp)
	}
	if errors.Is(err, library.ErrAuditAlreadyRunning) {
		t.Fatal("fallback unexpectedly returned already-running")
	}
}
