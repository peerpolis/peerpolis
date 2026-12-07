//go:build windows

package library

import (
	"os"
	"path/filepath"
	"testing"
)

func TestM192WindowsDeviceAndFreeBytes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if got := freeBytes(dir); got == 0 {
		t.Fatalf("freeBytes(%q) = 0, want > 0 on real Windows volume", dir)
	}
	child := filepath.Join(dir, "nonexistent", "nested")
	if got := freeBytes(child); got == 0 {
		t.Fatalf("freeBytes(%q) for non-existent child = 0, want > 0 via ancestor", child)
	}
	same, err := sameDevice(dir, child)
	if err != nil {
		t.Fatalf("sameDevice: %v", err)
	}
	if !same {
		t.Fatal("expected temp directory and nested child to report same Windows volume")
	}
}

func TestM192WindowsMoveIntoPlaceWithOpenReadHandle(t *testing.T) {
	t.Parallel()
	svc := &Service{}
	dir := t.TempDir()
	src := filepath.Join(dir, "staged.flac")
	dest := filepath.Join(dir, "canonical.flac")
	payload := []byte("windows-open-handle-payload")
	if err := os.WriteFile(src, payload, 0o640); err != nil {
		t.Fatalf("write src: %v", err)
	}

	// Hold an open read handle on src while moveIntoPlace runs: copy fallback commits dest
	// safely without deleting dest even if src deletion is blocked until handle close.
	f, err := os.Open(src)
	if err != nil {
		t.Fatalf("open src: %v", err)
	}
	err = svc.moveIntoPlace(src, dest)
	_ = f.Close()
	if err != nil {
		t.Fatalf("moveIntoPlace with open read handle: %v", err)
	}
	got, rerr := os.ReadFile(dest)
	if rerr != nil || string(got) != string(payload) {
		t.Fatalf("dest content = %q err=%v", got, rerr)
	}
	_ = os.Remove(src)
}
