package indexer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const defaultWatchDebounce = 300 * time.Millisecond

// WatchTarget identifies a registered local ShareMount watched by Watcher.
type WatchTarget struct {
	GroupID         string
	LocalPath       string
	ExcludeSubpaths []string
}

// ChangeCallback is invoked after debounced filesystem changes under a watched ShareMount.
type ChangeCallback func(ctx context.Context, target WatchTarget)

// Watcher uses pure-Go fsnotify to watch mounted user directories read-only and trigger re-indexing.
type Watcher struct {
	fsw      *fsnotify.Watcher
	debounce time.Duration
	onChange ChangeCallback
	logger   *slog.Logger

	mu      sync.Mutex
	targets map[string]WatchTarget // key: groupID + "|" + cleanPath
	timers  map[string]*time.Timer
	// watchRefs counts how many registered targets cover each watched
	// directory. The underlying fsnotify watch exists only while the count is
	// positive, so overlapping mounts share a single watch.
	watchRefs map[string]int // key: clean absolute directory path
	closed    bool
}

// NewWatcher creates a new ShareMount filesystem watcher.
func NewWatcher(onChange ChangeCallback, debounce time.Duration, logger *slog.Logger) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("new mount watcher: %w", err)
	}
	if debounce <= 0 {
		debounce = defaultWatchDebounce
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Watcher{
		fsw:       fsw,
		debounce:  debounce,
		onChange:  onChange,
		logger:    logger,
		targets:   make(map[string]WatchTarget),
		timers:    make(map[string]*time.Timer),
		watchRefs: make(map[string]int),
	}, nil
}

// AddMount registers a ShareMount path (file or directory) with optional excluded child paths.
func (w *Watcher) AddMount(target WatchTarget) error {
	if target.GroupID == "" || target.LocalPath == "" {
		return errors.New("watch mount: group_id and local_path are required")
	}
	absPath, err := normalizeMountPath(target.LocalPath)
	if err != nil {
		return fmt.Errorf("watch mount %q: abs: %w", target.LocalPath, err)
	}
	target.LocalPath = absPath

	normalizedExcludes := make([]string, 0, len(target.ExcludeSubpaths))
	for _, ex := range target.ExcludeSubpaths {
		if strings.TrimSpace(ex) == "" {
			continue
		}
		absEx := ex
		if !filepath.IsAbs(absEx) {
			absEx = filepath.Join(absPath, absEx)
		}
		absEx = filepath.Clean(absEx)
		if resolved, rerr := filepath.EvalSymlinks(absEx); rerr == nil {
			absEx = filepath.Clean(resolved)
		}
		normalizedExcludes = append(normalizedExcludes, absEx)
	}
	target.ExcludeSubpaths = normalizedExcludes

	key := target.GroupID + "|" + absPath

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("watch mount: watcher closed")
	}
	existing, exists := w.targets[key]
	w.mu.Unlock()

	if exists {
		if slices.Equal(existing.ExcludeSubpaths, target.ExcludeSubpaths) {
			// Adding an identical mount again is a no-op: it must not re-walk the
			// tree nor add refs that no RemoveMount will ever release.
			return nil
		}
		// Exclusions changed for the same mount: release the previous refs and
		// re-register below with the new exclusion set.
		w.releaseDirRefs(absPath)
		w.mu.Lock()
		delete(w.targets, key)
		w.mu.Unlock()
	}

	st, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("watch mount %q: stat: %w", absPath, err)
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("watch mount: watcher closed")
	}
	w.targets[key] = target
	w.mu.Unlock()

	if !st.IsDir() {
		// Files are not watchable inotify targets: watch their parent directory.
		if err := w.retainDir(filepath.Dir(absPath)); err != nil {
			return fmt.Errorf("watch mount file parent %q: %w", absPath, err)
		}
		return nil
	}

	return w.addDirRecursive(absPath, target.ExcludeSubpaths)
}

// HasMount reports whether a ShareMount target is currently registered for the
// given group and local path. The path is normalized like AddMount does, so both
// relative and symlinked spellings of the same path are accepted.
func (w *Watcher) HasMount(groupID, localPath string) bool {
	if groupID == "" || localPath == "" {
		return false
	}
	absPath, err := normalizeMountPath(localPath)
	if err != nil {
		return false
	}
	key := groupID + "|" + absPath

	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.targets[key]
	return ok
}

// WatchCount returns the number of directories with a positive watch refcount.
func (w *Watcher) WatchCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	count := 0
	for _, refs := range w.watchRefs {
		if refs > 0 {
			count++
		}
	}
	return count
}

// RemoveMount unregisters a previously watched ShareMount target, stops any
// pending debounce timer and releases the watch refs it contributed.
func (w *Watcher) RemoveMount(groupID, localPath string) {
	if groupID == "" || localPath == "" {
		return
	}
	absPath, err := normalizeMountPath(localPath)
	if err != nil {
		absPath = filepath.Clean(localPath)
	}
	key := groupID + "|" + absPath

	w.mu.Lock()
	_, existed := w.targets[key]
	delete(w.targets, key)
	if timer, ok := w.timers[key]; ok {
		timer.Stop()
		delete(w.timers, key)
	}
	w.mu.Unlock()

	if !existed {
		// Unknown target: never release refs owned by another mount.
		return
	}
	w.releaseDirRefs(absPath)
}

func (w *Watcher) addDirRecursive(root string, excludes []string) error {
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() {
			return nil
		}
		cleanP := filepath.Clean(p)
		for _, ex := range excludes {
			if cleanP == ex || isWithinRoot(ex, cleanP) {
				return filepath.SkipDir
			}
		}
		if err := w.retainDir(cleanP); err != nil {
			return err
		}
		return nil
	})
}

// retainDir takes one reference on dir and installs the fsnotify watch only on
// the 0 -> 1 transition, so overlapping mounts share a single watch.
func (w *Watcher) retainDir(dir string) error {
	dir = filepath.Clean(dir)

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return errors.New("watch mount: watcher closed")
	}
	if refs := w.watchRefs[dir]; refs > 0 {
		w.watchRefs[dir] = refs + 1
		return nil
	}
	if err := w.fsw.Add(dir); err != nil {
		return fmt.Errorf("watch dir %q: %w", dir, err)
	}
	w.watchRefs[dir] = 1
	return nil
}

// releaseDirRefs drops the references held by the mount rooted at root. It walks
// the filesystem so only directories that currently exist are considered, and
// skips walk errors (best effort). A file mount is represented by its parent
// directory and is handled by a single parent decrement.
func (w *Watcher) releaseDirRefs(root string) {
	root = filepath.Clean(root)

	w.mu.Lock()
	defer w.mu.Unlock()

	st, statErr := os.Stat(root)
	if statErr == nil && !st.IsDir() {
		w.releaseDirRefLocked(filepath.Dir(root))
		return
	}

	walkErr := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// The entry vanished or is unreadable: skip it and keep releasing
			// the rest of the tree.
			return nil
		}
		if d.IsDir() {
			w.releaseDirRefLocked(filepath.Clean(p))
		}
		return nil
	})
	if walkErr != nil {
		w.logger.Warn("mount watcher: release dir refs", "root", root, "err", walkErr)
	}
}

// releaseDirRefLocked drops one reference on dir. The caller must hold w.mu.
func (w *Watcher) releaseDirRefLocked(dir string) {
	dir = filepath.Clean(dir)

	refs, ok := w.watchRefs[dir]
	if !ok || refs <= 0 {
		return
	}
	if refs > 1 {
		w.watchRefs[dir] = refs - 1
		return
	}
	delete(w.watchRefs, dir)
	if w.closed {
		return
	}
	if err := w.fsw.Remove(dir); err != nil {
		w.logger.Warn("mount watcher: remove watch", "dir", dir, "err", err)
	}
}

// normalizeMountPath resolves a mount path to a clean absolute path with symlinks
// evaluated (best effort, exactly like AddMount does).
func normalizeMountPath(localPath string) (string, error) {
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		return "", err
	}
	absPath = filepath.Clean(absPath)
	if resolved, rerr := filepath.EvalSymlinks(absPath); rerr == nil {
		absPath = filepath.Clean(resolved)
	}
	return absPath, nil
}

// Run processes fsnotify events until ctx is canceled, then closes the watcher cleanly.
func (w *Watcher) Run(ctx context.Context) error {
	defer func() { _ = w.Close() }()

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-w.fsw.Events:
			if !ok {
				return nil
			}
			w.handleEvent(ctx, ev)
		case err, ok := <-w.fsw.Errors:
			if !ok {
				return nil
			}
			w.logger.Warn("mount watcher error", "err", err)
		}
	}
}

func (w *Watcher) handleEvent(ctx context.Context, ev fsnotify.Event) {
	if ev.Name == "" {
		return
	}
	if ev.Op&(fsnotify.Create|fsnotify.Write|fsnotify.Remove|fsnotify.Rename) == 0 {
		return
	}
	cleanName := filepath.Clean(ev.Name)

	// Automatically watch newly created subdirectories unless excluded.
	if ev.Op&fsnotify.Create != 0 {
		if st, err := os.Stat(cleanName); err == nil && st.IsDir() {
			w.watchCreatedSubdir(cleanName)
		}
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.onChange == nil {
		return
	}

	for key, target := range w.targets {
		if !targetMatchesPath(target, cleanName) {
			continue
		}
		tCopy := target
		if existing, ok := w.timers[key]; ok {
			existing.Stop()
		}
		w.timers[key] = time.AfterFunc(w.debounce, func() {
			if ctx.Err() != nil {
				return
			}
			w.onChange(ctx, tCopy)
		})
	}
}

func (w *Watcher) watchCreatedSubdir(dir string) {
	w.mu.Lock()
	targets := make([]WatchTarget, 0, len(w.targets))
	for _, t := range w.targets {
		targets = append(targets, t)
	}
	w.mu.Unlock()

	// Every matching mount retains its own ref for the new directory (and its
	// descendants) so that removing one overlapping mount keeps the shared
	// fsnotify watches alive for the others.
	for _, t := range targets {
		if targetMatchesPath(t, dir) {
			_ = w.addDirRecursive(dir, t.ExcludeSubpaths)
		}
	}
}

func targetMatchesPath(target WatchTarget, changedPath string) bool {
	if !isWithinRoot(target.LocalPath, changedPath) {
		return false
	}
	for _, ex := range target.ExcludeSubpaths {
		if isWithinRoot(ex, changedPath) {
			return false
		}
	}
	return true
}

// Close stops all pending debounce timers and closes the underlying fsnotify watcher.
func (w *Watcher) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	for k, timer := range w.timers {
		timer.Stop()
		delete(w.timers, k)
	}
	w.mu.Unlock()
	return w.fsw.Close()
}
