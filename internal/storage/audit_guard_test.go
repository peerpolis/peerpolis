package storage

import "testing"

func TestM30_2LibraryAuditGuardTryBeginAndState(t *testing.T) {
	var guard LibraryAuditGuard
	if !guard.TryBegin() {
		t.Fatal("first TryBegin failed")
	}
	if guard.TryBegin() {
		t.Fatal("second TryBegin succeeded while the guard was held")
	}
	if _, ok := guard.Last(); ok {
		t.Fatal("Last reported state before Finish")
	}
	want := LibraryAuditState{
		CompletedAt:    1700000000,
		OrphanFiles:    3,
		OrphanBytes:    4096,
		ReclaimedFiles: 2,
		ReclaimedBytes: 2048,
		Reattached:     1,
		Missing:        1,
		DanglingPins:   1,
		RefsDrift:      2,
		RefsRepaired:   2,
		Partial:        true,
	}
	guard.Finish(want)
	got, ok := guard.Last()
	if !ok {
		t.Fatal("Last did not report a finished pass")
	}
	if got != want {
		t.Fatalf("Last = %+v, want %+v", got, want)
	}
	if !guard.TryBegin() {
		t.Fatal("TryBegin failed after Finish released the guard")
	}
	guard.Abort()
	if state, ok := guard.Last(); !ok || state != want {
		t.Fatalf("Abort changed the published state: %+v ok=%t", state, ok)
	}
	if !guard.TryBegin() {
		t.Fatal("TryBegin failed after Abort released the guard")
	}
	guard.Abort()
}
