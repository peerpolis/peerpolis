//go:build !windows

package data

import (
	"os"
	"syscall"
	"testing"
)

// filesShareInode reports whether both paths resolve to the same file.
func filesShareInode(t *testing.T, a, b string) bool {
	t.Helper()
	sa, err := os.Stat(a)
	if err != nil {
		t.Fatalf("stat %q: %v", a, err)
	}
	sb, err := os.Stat(b)
	if err != nil {
		t.Fatalf("stat %q: %v", b, err)
	}
	return os.SameFile(sa, sb)
}

// linkCount returns the hard-link count of path.
func linkCount(t *testing.T, path string) uint64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %q: %v", path, err)
	}
	stat, ok := st.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("unexpected stat type for %q", path)
	}
	return uint64(stat.Nlink)
}

// assertPromotionLinkCount asserts the POSIX hard-link count of path.
func assertPromotionLinkCount(t *testing.T, path string, want uint64) {
	t.Helper()
	if got := linkCount(t, path); got != want {
		t.Fatalf("link count of %q = %d, want %d", path, got, want)
	}
}
