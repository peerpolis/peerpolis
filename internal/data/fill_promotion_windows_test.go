//go:build windows

package data

import (
	"os"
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

// linkCount is not exposed on Windows; hard-link assertions are POSIX-only.
func linkCount(_ *testing.T, _ string) uint64 { return 0 }

// assertPromotionLinkCount is a no-op on Windows (hard-link counts are POSIX-only).
func assertPromotionLinkCount(_ *testing.T, _ string, _ uint64) {}
