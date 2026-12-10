package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM30LibraryAuditCLIReattachAndRefs(t *testing.T) {
	client := newM30AuditCLIClient()
	client.resp = &pbv1.AuditLibraryResponse{
		Fixed:               true,
		ScannedFiles:        1,
		OrphanFiles:         1,
		OrphanBytes:         10,
		ReclaimedFiles:      1,
		ReclaimedBytes:      10,
		LibraryScannedFiles: 4,
		ReattachedItems:     1,
		MissingItems:        1,
		DuplicateFiles:      2,
		HashedFiles:         3,
		HashedBytes:         900,
		Truncated:           true,
		RefsChecked:         5,
		RefsDrift:           2,
		RefsRepaired:        2,
		DanglingPins:        1,
		ExpiredPins:         1,
		MissingBytesPins:    1,
		Warnings:            []string{"budget_exceeded"},
	}
	var out bytes.Buffer
	if err := runLibraryCommand(context.Background(), client,
		[]string{"audit", "--fix", "--reattach", "--repair-refs"}, false, &out); err != nil {
		t.Fatalf("library audit: %v", err)
	}
	if !client.got.GetFix() || !client.got.GetReattach() || !client.got.GetRepairRefs() {
		t.Fatalf("request = %+v", client.got)
	}
	for _, want := range []string{
		"library_scanned_files=4",
		"reattached_items=1",
		"missing_items=1",
		"refs_checked=5",
		"refs_repaired=2",
		"dangling_pins=1",
		"warning=budget_exceeded",
		"fixed",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output missing %q:\n%s", want, out.String())
		}
	}
}
