package indexer

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// newTestWatcher creates a watcher backed by the real fsnotify backend. Callers
// are responsible for closing it via t.Cleanup.
func newTestWatcher(t *testing.T) *Watcher {
	t.Helper()
	w, err := NewWatcher(nil, 0, nil)
	if err != nil {
		t.Fatalf("NewWatcher: %v", err)
	}
	return w
}

func mustMkdirAll(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if err := os.MkdirAll(p, 0o750); err != nil {
			t.Fatalf("mkdir all %q: %v", p, err)
		}
	}
}

func countDirs(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %q: %v", root, err)
	}
	return count
}

func TestWatcherHasMount(t *testing.T) {
	w := newTestWatcher(t)
	t.Cleanup(func() { _ = w.Close() })

	dir := t.TempDir()
	if err := w.AddMount(WatchTarget{GroupID: "a", LocalPath: dir}); err != nil {
		t.Fatalf("AddMount: %v", err)
	}
	if !w.HasMount("a", dir) {
		t.Errorf("HasMount(a, %q) = false, want true", dir)
	}
	if w.HasMount("b", dir) {
		t.Errorf("HasMount(b, %q) = true, want false", dir)
	}

	w.RemoveMount("a", dir)
	if w.HasMount("a", dir) {
		t.Errorf("HasMount(a, %q) after RemoveMount = true, want false", dir)
	}
}

func TestWatcherRefcountsSharedPath(t *testing.T) {
	w := newTestWatcher(t)
	t.Cleanup(func() { _ = w.Close() })

	dir := t.TempDir()
	mustMkdirAll(t, filepath.Join(dir, "sub1"), filepath.Join(dir, "sub2", "nested"))
	wantDirs := countDirs(t, dir)

	for _, groupID := range []string{"a", "b"} {
		if err := w.AddMount(WatchTarget{GroupID: groupID, LocalPath: dir}); err != nil {
			t.Fatalf("AddMount(%q): %v", groupID, err)
		}
	}
	if got := len(w.fsw.WatchList()); got == 0 {
		t.Fatal("fsnotify WatchList is empty after AddMount, want installed watches")
	}
	if got := w.WatchCount(); got != wantDirs {
		t.Fatalf("WatchCount() = %d, want %d (one ref per directory per mount)", got, wantDirs)
	}

	w.RemoveMount("a", dir)

	if !w.HasMount("b", dir) {
		t.Error("HasMount(b) = false after RemoveMount(a), want true")
	}
	if got := len(w.fsw.WatchList()); got == 0 {
		t.Error("fsnotify WatchList is empty after RemoveMount(a), want shared watches kept")
	}
	if got := w.WatchCount(); got != wantDirs {
		t.Errorf("WatchCount() = %d after RemoveMount(a), want %d", got, wantDirs)
	}

	w.RemoveMount("b", dir)

	if got := w.WatchCount(); got != 0 {
		t.Errorf("WatchCount() = %d after removing both mounts, want 0", got)
	}
	if got := len(w.fsw.WatchList()); got != 0 {
		t.Errorf("fsnotify WatchList has %d entries after removing both mounts, want 0 (no leaked watches)", got)
	}
}

func TestWatcherIdempotentAdd(t *testing.T) {
	w := newTestWatcher(t)
	t.Cleanup(func() { _ = w.Close() })

	dir := t.TempDir()
	mustMkdirAll(t, filepath.Join(dir, "sub1"), filepath.Join(dir, "sub2"))
	wantDirs := countDirs(t, dir)

	target := WatchTarget{GroupID: "a", LocalPath: dir}
	if err := w.AddMount(target); err != nil {
		t.Fatalf("first AddMount: %v", err)
	}
	if err := w.AddMount(target); err != nil {
		t.Fatalf("second AddMount: %v", err)
	}
	if got := w.WatchCount(); got != wantDirs {
		t.Fatalf("WatchCount() = %d after duplicate AddMount, want %d", got, wantDirs)
	}
	if got := len(w.fsw.WatchList()); got != wantDirs {
		t.Errorf("fsnotify WatchList has %d entries after duplicate AddMount, want %d", got, wantDirs)
	}

	w.RemoveMount("a", dir)
	if got := w.WatchCount(); got != 0 {
		t.Errorf("WatchCount() = %d after RemoveMount, want 0", got)
	}
	if got := len(w.fsw.WatchList()); got != 0 {
		t.Errorf("fsnotify WatchList has %d entries after RemoveMount, want 0", got)
	}
}

func TestWatcherFileTarget(t *testing.T) {
	w := newTestWatcher(t)
	t.Cleanup(func() { _ = w.Close() })

	dir := t.TempDir()
	file := filepath.Join(dir, "track.flac")
	if err := os.WriteFile(file, []byte("not a real flac"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	if err := w.AddMount(WatchTarget{GroupID: "a", LocalPath: file}); err != nil {
		t.Fatalf("AddMount(file): %v", err)
	}
	if !w.HasMount("a", file) {
		t.Error("HasMount(a, file) = false, want true")
	}
	if got := w.WatchCount(); got != 1 {
		t.Fatalf("WatchCount() = %d for a file mount, want 1 (its parent directory)", got)
	}

	watchList := w.fsw.WatchList()
	if len(watchList) != 1 {
		t.Fatalf("fsnotify WatchList has %d entries for a file mount, want 1", len(watchList))
	}
	wantParent := dir
	if resolved, err := filepath.EvalSymlinks(file); err == nil {
		wantParent = filepath.Dir(resolved)
	}
	if got := filepath.Clean(watchList[0]); got != filepath.Clean(wantParent) {
		t.Fatalf("fsnotify watches %q, want parent directory %q", got, wantParent)
	}

	w.RemoveMount("a", file)
	if got := w.WatchCount(); got != 0 {
		t.Errorf("WatchCount() = %d after RemoveMount(file), want 0", got)
	}
	if got := len(w.fsw.WatchList()); got != 0 {
		t.Errorf("fsnotify WatchList has %d entries after RemoveMount(file), want 0", got)
	}
}
