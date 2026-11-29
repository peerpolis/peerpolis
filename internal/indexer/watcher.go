package indexer

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
	closed  bool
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
		fsw:      fsw,
		debounce: debounce,
		onChange: onChange,
		logger:   logger,
		targets:  make(map[string]WatchTarget),
		timers:   make(map[string]*time.Timer),
	}, nil
}

// AddMount registers a ShareMount path (file or directory) with optional excluded child paths.
func (w *Watcher) AddMount(target WatchTarget) error {
	if target.GroupID == "" || target.LocalPath == "" {
		return errors.New("watch mount: group_id and local_path are required")
	}
	absPath, err := filepath.Abs(target.LocalPath)
	if err != nil {
		return fmt.Errorf("watch mount %q: abs: %w", target.LocalPath, err)
	}
	absPath = filepath.Clean(absPath)
	if resolved, rerr := filepath.EvalSymlinks(absPath); rerr == nil {
		absPath = filepath.Clean(resolved)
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

	st, err := os.Stat(absPath)
	if err != nil {
		return fmt.Errorf("watch mount %q: stat: %w", absPath, err)
	}

	key := target.GroupID + "|" + absPath

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("watch mount: watcher closed")
	}
	w.targets[key] = target
	w.mu.Unlock()

	if !st.IsDir() {
		if err := w.fsw.Add(filepath.Dir(absPath)); err != nil {
			return fmt.Errorf("watch mount file parent %q: %w", absPath, err)
		}
		return nil
	}

	return w.addDirRecursive(absPath, target.ExcludeSubpaths)
}

// RemoveMount unregisters a previously watched ShareMount target and stops any pending debounce timer.
func (w *Watcher) RemoveMount(groupID, localPath string) {
	if groupID == "" || localPath == "" {
		return
	}
	absPath, err := filepath.Abs(localPath)
	if err != nil {
		absPath = localPath
	}
	absPath = filepath.Clean(absPath)
	if resolved, rerr := filepath.EvalSymlinks(absPath); rerr == nil {
		absPath = filepath.Clean(resolved)
	}
	key := groupID + "|" + absPath

	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.targets, key)
	if timer, ok := w.timers[key]; ok {
		timer.Stop()
		delete(w.timers, key)
	}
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
		if err := w.fsw.Add(cleanP); err != nil {
			return fmt.Errorf("watch dir %q: %w", cleanP, err)
		}
		return nil
	})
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

	for _, t := range targets {
		if targetMatchesPath(t, dir) {
			_ = w.addDirRecursive(dir, t.ExcludeSubpaths)
			return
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
