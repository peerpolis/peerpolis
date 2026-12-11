package youtubesource

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/lrstanley/go-ytdlp"
	"github.com/peerpolis/peerpolis/internal/config"
)

const (
	minSupportedYtDlpVersion = "2024.01.01"
	recommendedYtDlpVersion  = "2025.01.01"
	// Probe must survive a cold Python start and CPU contention: 5 s killed
	// yt-dlp with "signal: killed" and poisoned the capability cache for 5 min.
	probeTimeout        = 20 * time.Second
	probeMaxOutputBytes = 4096
	probeCacheTTL       = 5 * time.Minute
	// A failed probe is transient (timeout/kill/ooms): retry soon instead of
	// disabling YouTube Music for the full success TTL.
	probeFailureCacheTTL = 30 * time.Second
	managedYtDlpUnix     = "yt-dlp"
	managedYtDlpWindows  = "yt-dlp.exe"
	managedFFmpegUnix    = "ffmpeg"
	managedFFmpegWindows = "ffmpeg.exe"
)

// binaryInstallFunc installs yt-dlp or ffmpeg into toolsDir and returns the
// installed executable path. Overridden in hermetic tests.
type binaryInstallFunc func(ctx context.Context, toolsDir string, upgrade bool) (string, error)

// BinaryManager discovers, probes, and optionally installs yt-dlp and ffmpeg.
type BinaryManager struct {
	cfg      func() config.YouTubeConfig
	toolsDir string
	now      func() time.Time

	installYtDlp  binaryInstallFunc
	installFFmpeg binaryInstallFunc

	mu        sync.Mutex
	cached    *Capability
	cachedAt  time.Time
	cacheTTL  time.Duration
	probeMu   sync.Mutex
	installMu sync.Mutex
}

// NewBinaryManager constructs a BinaryManager using toolsDir (typically
// config.Paths.ToolsDir) for daemon-managed tool binaries.
func NewBinaryManager(cfg func() config.YouTubeConfig, toolsDir string) *BinaryManager {
	m := &BinaryManager{
		cfg:      cfg,
		toolsDir: strings.TrimSpace(toolsDir),
		now:      func() time.Time { return time.Now().UTC() },
	}
	m.installYtDlp = m.defaultInstallYtDlp
	m.installFFmpeg = m.defaultInstallFFmpeg
	return m
}

func (m *BinaryManager) freshCached(cfg config.YouTubeConfig) (Capability, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cached == nil || m.cached.Enabled != cfg.Enabled {
		return Capability{}, false
	}
	ttl := m.cacheTTL
	if ttl <= 0 {
		ttl = probeCacheTTL
	}
	if m.now().Sub(m.cachedAt) >= ttl {
		return Capability{}, false
	}
	cp := *m.cached
	return cp, true
}

// Invalidate clears the cached capability snapshot.
func (m *BinaryManager) Invalidate() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.cached = nil
	m.cachedAt = time.Time{}
	m.mu.Unlock()
}

// Probe resolves yt-dlp and optional ffmpeg, executes bounded --version checks,
// and returns the effective Capability state. It never triggers network installs.
func (m *BinaryManager) Probe(ctx context.Context) Capability {
	if m == nil {
		return Capability{State: CapabilityDisabled, Message: "YouTube Music source is unavailable."}
	}
	var cfg config.YouTubeConfig
	if m.cfg != nil {
		cfg = m.cfg()
	}

	if cp, ok := m.freshCached(cfg); ok {
		return cp
	}

	// Single-flight: concurrent searches must not spawn parallel probes (each
	// one can be killed by CPU contention).
	m.probeMu.Lock()
	defer m.probeMu.Unlock()
	if cp, ok := m.freshCached(cfg); ok {
		return cp
	}

	cap := m.probeUncached(ctx, cfg)
	ttl := probeCacheTTL
	if cap.State == CapabilityInvalidBinary {
		ttl = probeFailureCacheTTL
	}
	m.mu.Lock()
	m.cached = &cap
	m.cachedAt = m.now()
	m.cacheTTL = ttl
	m.mu.Unlock()
	return cap
}

func (m *BinaryManager) probeUncached(ctx context.Context, cfg config.YouTubeConfig) Capability {
	cap := Capability{
		Enabled:      cfg.Enabled,
		MinSupported: minSupportedYtDlpVersion,
	}

	ffmpegPath, _ := m.resolveBinary(cfg.FFmpegPath, managedFFmpegName(), "ffmpeg", cfg.AllowSystemPath)
	if ffmpegPath != "" {
		if ver, err := runVersionProbe(ctx, ffmpegPath, "-version"); err == nil {
			cap.FFmpegAvailable = true
			cap.FFmpegVersion = parseFFmpegVersion(ver)
			cap.FFmpegPath = ffmpegPath
		}
	}

	ytPath, source, err := m.resolveYtDlp(cfg)
	if err != nil {
		if !cfg.Enabled {
			cap.State = CapabilityDisabled
			cap.Message = "YouTube Music source is disabled. Enable it in Settings to use YouTube Music."
			return cap
		}
		if errors.Is(err, ErrBinaryInvalid) {
			cap.State = CapabilityInvalidBinary
			cap.Message = err.Error()
			return cap
		}
		cap.State = CapabilityMissing
		cap.Message = "yt-dlp binary was not found. Install yt-dlp or configure youtube.binary_path."
		return cap
	}

	verRaw, perr := runVersionProbe(ctx, ytPath, "--version")
	if perr != nil {
		if !cfg.Enabled {
			cap.State = CapabilityDisabled
			cap.Message = "YouTube Music source is disabled."
			return cap
		}
		cap.State = CapabilityInvalidBinary
		cap.YtDlpSource = source
		cap.YtDlpPath = ytPath
		cap.Message = fmt.Sprintf("yt-dlp version probe failed: %v", perr)
		return cap
	}

	ver := strings.TrimSpace(verRaw)
	if line, _, ok := strings.Cut(ver, "\n"); ok {
		ver = strings.TrimSpace(line)
	}
	cap.YtDlpVersion = ver
	cap.YtDlpSource = source
	cap.YtDlpPath = ytPath

	if !cfg.Enabled {
		cap.State = CapabilityDisabled
		cap.Message = "YouTube Music source is disabled."
		return cap
	}

	if compareYtDlpVersion(ver, minSupportedYtDlpVersion) < 0 {
		cap.State = CapabilityOutdated
		cap.UpgradeRecommended = true
		cap.Message = fmt.Sprintf("yt-dlp %s is below the minimum supported version (%s). Upgrade yt-dlp.", ver, minSupportedYtDlpVersion)
		return cap
	}
	if compareYtDlpVersion(ver, recommendedYtDlpVersion) < 0 {
		cap.State = CapabilityOutdated
		cap.UpgradeRecommended = true
		cap.Message = fmt.Sprintf("yt-dlp %s is outdated (recommended >= %s). Upgrading improves YouTube Music reliability.", ver, recommendedYtDlpVersion)
		return cap
	}

	cap.State = CapabilityReady
	if cap.FFmpegAvailable {
		cap.Message = fmt.Sprintf("yt-dlp %s ready (ffmpeg %s available).", ver, cap.FFmpegVersion)
	} else {
		cap.Message = fmt.Sprintf("yt-dlp %s ready (ffmpeg absent; native m4a/opus playback and downloads active).", ver)
	}
	return cap
}

func (m *BinaryManager) resolveYtDlp(cfg config.YouTubeConfig) (path, source string, err error) {
	if explicit := strings.TrimSpace(cfg.BinaryPath); explicit != "" {
		valid, verr := validateExecutableFile(explicit)
		if verr != nil {
			return "", "config", fmt.Errorf("%w: configured youtube.binary_path %q: %v", ErrBinaryInvalid, explicit, verr)
		}
		return valid, "config", nil
	}
	if m.toolsDir != "" {
		managed := filepath.Join(m.toolsDir, managedYtDlpName())
		if valid, verr := validateExecutableFile(managed); verr == nil {
			return valid, "managed", nil
		}
	}
	if cfg.AllowSystemPath {
		if found, lerr := exec.LookPath("yt-dlp"); lerr == nil {
			if valid, verr := validateExecutableFile(found); verr == nil {
				return valid, "path", nil
			}
		}
	}
	return "", "", ErrBinaryMissing
}

func (m *BinaryManager) resolveBinary(explicit, managedName, lookName string, allowPath bool) (string, string) {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		if valid, err := validateExecutableFile(trimmed); err == nil {
			return valid, "config"
		}
		return "", ""
	}
	if m.toolsDir != "" && managedName != "" {
		managed := filepath.Join(m.toolsDir, managedName)
		if valid, err := validateExecutableFile(managed); err == nil {
			return valid, "managed"
		}
	}
	if allowPath && lookName != "" {
		if found, err := exec.LookPath(lookName); err == nil {
			if valid, verr := validateExecutableFile(found); verr == nil {
				return valid, "path"
			}
		}
	}
	return "", ""
}

// Install performs an explicit, checksum-verified installation (or upgrade) of
// yt-dlp into toolsDir, and optionally ffmpeg.
func (m *BinaryManager) Install(ctx context.Context, upgrade, includeFFmpeg bool) (InstallResult, error) {
	if m == nil || m.toolsDir == "" {
		return InstallResult{}, fmt.Errorf("%w: tools directory is unavailable", ErrBinaryInvalid)
	}
	m.installMu.Lock()
	defer m.installMu.Unlock()

	var cfg config.YouTubeConfig
	if m.cfg != nil {
		cfg = m.cfg()
	}
	if strings.TrimSpace(cfg.BinaryPath) != "" && !upgrade {
		if valid, err := validateExecutableFile(cfg.BinaryPath); err == nil {
			m.Invalidate()
			cap := m.Probe(ctx)
			return InstallResult{
				State: cap.State, YtDlpVersion: cap.YtDlpVersion, BinaryPath: valid,
				FFmpegAvailable: cap.FFmpegAvailable, Message: cap.Message,
			}, nil
		}
	}

	if err := os.MkdirAll(m.toolsDir, 0o750); err != nil {
		return InstallResult{}, fmt.Errorf("create tools dir %q: %w", m.toolsDir, err)
	}

	installedPath, err := m.installYtDlp(ctx, m.toolsDir, upgrade)
	if err != nil {
		return InstallResult{}, err
	}

	if includeFFmpeg && m.installFFmpeg != nil {
		if _, ferr := m.installFFmpeg(ctx, m.toolsDir, upgrade); ferr != nil {
			return InstallResult{}, fmt.Errorf("install ffmpeg: %w", ferr)
		}
	}

	m.Invalidate()
	cap := m.probeUncached(ctx, cfg)
	m.mu.Lock()
	m.cached = &cap
	m.cachedAt = m.now()
	m.mu.Unlock()

	return InstallResult{
		State:           cap.State,
		YtDlpVersion:    cap.YtDlpVersion,
		BinaryPath:      installedPath,
		FFmpegAvailable: cap.FFmpegAvailable,
		Message:         cap.Message,
	}, nil
}

func (m *BinaryManager) defaultInstallYtDlp(ctx context.Context, toolsDir string, upgrade bool) (string, error) {
	if upgrade {
		_ = ytdlp.RemoveInstallCache()
	}
	resolved, err := ytdlp.Install(ctx, &ytdlp.InstallOptions{
		DisableSystem:        true,
		DisableChecksum:      false,
		AllowVersionMismatch: !upgrade,
	})
	if err != nil {
		return "", fmt.Errorf("install yt-dlp (checksum verified): %w", err)
	}
	dest := filepath.Join(toolsDir, managedYtDlpName())
	if err := copyExecutableAtomic(resolved.Executable, dest); err != nil {
		return "", fmt.Errorf("stage managed yt-dlp: %w", err)
	}
	return dest, nil
}

func (m *BinaryManager) defaultInstallFFmpeg(ctx context.Context, toolsDir string, upgrade bool) (string, error) {
	if upgrade {
		_ = ytdlp.RemoveInstallCache()
	}
	resolved, err := ytdlp.InstallFFmpeg(ctx, &ytdlp.InstallFFmpegOptions{
		DisableSystem: true,
	})
	if err != nil {
		return "", err
	}
	dest := filepath.Join(toolsDir, managedFFmpegName())
	if err := copyExecutableAtomic(resolved.Executable, dest); err != nil {
		return "", fmt.Errorf("stage managed ffmpeg: %w", err)
	}
	return dest, nil
}

func copyExecutableAtomic(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	tmp, err := os.CreateTemp(filepath.Dir(dst), ".tool-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := io.Copy(tmp, in); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o755); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func validateExecutableFile(raw string) (string, error) {
	if !filepath.IsAbs(raw) {
		return "", errors.New("path must be absolute")
	}
	resolved, err := filepath.EvalSymlinks(raw)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("not a regular file")
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o111 == 0 {
		return "", errors.New("file is not executable")
	}
	return resolved, nil
}

func runVersionProbe(ctx context.Context, binPath string, arg string) (string, error) {
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	cmd := exec.CommandContext(pctx, binPath, arg)
	var out limitedBuffer
	out.max = probeMaxOutputBytes
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		if pctx.Err() == context.DeadlineExceeded {
			return "", ErrTimeout
		}
		return "", err
	}
	return out.String(), nil
}

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	remain := l.max - l.buf.Len()
	if remain > 0 {
		if len(p) > remain {
			_, _ = l.buf.Write(p[:remain])
		} else {
			_, _ = l.buf.Write(p)
		}
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string { return l.buf.String() }

func parseFFmpegVersion(raw string) string {
	first, _, _ := strings.Cut(strings.TrimSpace(raw), "\n")
	fields := strings.Fields(first)
	for i := 0; i < len(fields)-1; i++ {
		if fields[i] == "version" {
			return fields[i+1]
		}
	}
	return strings.TrimSpace(first)
}

// compareYtDlpVersion compares yt-dlp CalVer strings ("YYYY.MM.DD[.N]") lexicographically
// per dot-separated integer component. Unparseable versions compare lower than valid ones.
func compareYtDlpVersion(a, b string) int {
	pa := parseCalVer(a)
	pb := parseCalVer(b)
	if len(pa) == 0 && len(pb) == 0 {
		return strings.Compare(a, b)
	}
	if len(pa) == 0 {
		return -1
	}
	if len(pb) == 0 {
		return 1
	}
	n := len(pa)
	if len(pb) > n {
		n = len(pb)
	}
	for i := 0; i < n; i++ {
		va, vb := 0, 0
		if i < len(pa) {
			va = pa[i]
		}
		if i < len(pb) {
			vb = pb[i]
		}
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
	}
	return 0
}

func parseCalVer(raw string) []int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	// Strip optional suffix like "-dev" or "+...".
	if idx := strings.IndexAny(raw, "-+"); idx >= 0 {
		raw = raw[:idx]
	}
	parts := strings.Split(raw, ".")
	if len(parts) < 2 {
		return nil
	}
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			return nil
		}
		val := 0
		for _, ch := range p {
			if ch < '0' || ch > '9' {
				return nil
			}
			val = val*10 + int(ch-'0')
		}
		out = append(out, val)
	}
	return out
}

func managedYtDlpName() string {
	if runtime.GOOS == "windows" {
		return managedYtDlpWindows
	}
	return managedYtDlpUnix
}

func managedFFmpegName() string {
	if runtime.GOOS == "windows" {
		return managedFFmpegWindows
	}
	return managedFFmpegUnix
}
