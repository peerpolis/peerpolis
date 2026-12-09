package fsutil

import (
	"os"
	"path/filepath"
	"testing"
)

// A truncated-then-sparsely-written file must report its allocated blocks, not its
// apparent length, on platforms that expose them.
func TestM28_1AllocatedFileBytesPrefersBlocksForSparseFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.spill")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	const apparent = int64(64 << 20)
	if err := f.Truncate(apparent); err != nil {
		_ = f.Close()
		t.Fatalf("truncate: %v", err)
	}
	if _, err := f.WriteAt([]byte("peerpolis"), 0); err != nil {
		_ = f.Close()
		t.Fatalf("write: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	allocated := AllocatedFileBytes(path)
	if allocated == 0 {
		t.Fatal("allocated bytes reported as zero")
	}
	if allocated >= uint64(apparent) {
		t.Skipf("filesystem reports no sparse allocation (allocated=%d apparent=%d)", allocated, apparent)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if allocated > uint64(info.Size()) {
		t.Fatalf("allocated %d exceeds apparent %d", allocated, info.Size())
	}
}

func TestM28_1AllocatedDirBytesIncludesSpillAndRegularFiles(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "debrid", "hash")
	if err := os.MkdirAll(filepath.Join(sub, "0"), 0o750); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sub, "0", "data.bin"), make([]byte, 4096), 0o600); err != nil {
		t.Fatalf("write data.bin: %v", err)
	}
	spill, err := os.OpenFile(filepath.Join(sub, "data.spill"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatalf("open spill: %v", err)
	}
	if err := spill.Truncate(8 << 20); err != nil {
		_ = spill.Close()
		t.Fatalf("truncate spill: %v", err)
	}
	if _, err := spill.WriteAt([]byte("x"), 0); err != nil {
		_ = spill.Close()
		t.Fatalf("write spill: %v", err)
	}
	if err := spill.Close(); err != nil {
		t.Fatalf("close spill: %v", err)
	}

	total := AllocatedDirBytes(dir)
	if total < 4096 {
		t.Fatalf("allocated dir total %d must include the regular file", total)
	}
	if total >= 8<<20 {
		t.Skipf("filesystem reports no sparse allocation (total=%d)", total)
	}
}

func TestM28_1AllocatedHelpersTolerateMissingPaths(t *testing.T) {
	if got := AllocatedFileBytes(filepath.Join(t.TempDir(), "nope")); got != 0 {
		t.Fatalf("missing file = %d, want 0", got)
	}
	if got := AllocatedDirBytes(""); got != 0 {
		t.Fatalf("empty dir = %d, want 0", got)
	}
	if got := AllocatedDirBytes(filepath.Join(t.TempDir(), "nope")); got != 0 {
		t.Fatalf("missing dir = %d, want 0", got)
	}
}
