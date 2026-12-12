package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

const (
	// DefaultHTTPStreamAddr is the default local HTTP Range media streaming endpoint.
	DefaultHTTPStreamAddr = "127.0.0.1:17420"
	// DefaultGRPCAddr is the default local gRPC control endpoint.
	DefaultGRPCAddr = "127.0.0.1:17421"
	// DefaultStreamCacheMaxBytes is the default ephemeral streaming read-ahead cache ceiling (512 MiB).
	DefaultStreamCacheMaxBytes uint64 = 512 * 1024 * 1024
	// DefaultStreamCacheTTLSeconds is the default idle TTL for ephemeral streaming cache swarms (30 minutes).
	DefaultStreamCacheTTLSeconds uint64 = 1800
	// DefaultUltrapeerQueryTTL is the default hop limit for federated Ultrapeer search queries per SPEC.md Section 4.2.
	DefaultUltrapeerQueryTTL uint32 = 3
	// DefaultLargeGroupPeerThreshold is the peer count threshold above which non-public groups enable Ultrapeer routing.
	DefaultLargeGroupPeerThreshold = 5000

	// Core M33 defaults. Proxy and filter are off; transfer limits are unlimited
	// and seed goals are disabled, so an untouched config keeps M0-M32 behaviour.
	DefaultProxyHealthIntervalSeconds = 5
	DefaultProxyHealthTimeoutSeconds  = 2
	DefaultProxyFailureThreshold      = 3
	DefaultProxyRecoverBackoffSeconds = 30
	DefaultOpenQueueMaxWaitMS         = 5000
	DefaultOpenQueueMaxDepth          = 64
	MaxOpenQueueMaxWaitMS             = 120000
	MaxOpenQueueMaxDepth              = 1024
	MaxFilterReloadSeconds            = 3600
	MinProxyHealthIntervalSeconds     = 1
	MaxProxyHealthIntervalSeconds     = 300
	MinProxyHealthTimeoutSeconds      = 1
	MaxProxyHealthTimeoutSeconds      = 60
	MaxProxyFailureThreshold          = 20
)

// Paths holds all XDG-compliant filesystem locations defined in SPEC.md Section 5.1.
type Paths struct {
	DataDir         string
	IdentityDir     string
	UserKeyPath     string
	DeviceKeyPath   string
	NodeKeyPath     string
	DeviceCertPath  string
	DBDir           string
	DBPath          string
	StorageDir      string
	ManifestsDir    string
	GroupPoolDir    string
	StreamCacheDir  string
	ArchiveCacheDir string
	LibraryDir      string
	ToolsDir        string
	ConfigPath      string
	GRPCSocketPath  string
}

// errStoragePathNotAbsolute is the sentinel wrapped by ResolvePathsWithOverrides
// when a storage path override is not an absolute filesystem path.
var errStoragePathNotAbsolute = errors.New("must be absolute")

// StoragePathOverrides holds optional absolute overrides for the two storage
// directories that can be relocated independently of the data directory.
type StoragePathOverrides struct {
	// GroupPoolDir overrides Paths.GroupPoolDir when non-empty.
	GroupPoolDir string
	// StreamCacheDir overrides Paths.StreamCacheDir when non-empty.
	StreamCacheDir string
	// LibraryDir overrides Paths.LibraryDir when non-empty.
	LibraryDir string
	// ArchiveCacheDir overrides Paths.ArchiveCacheDir when non-empty.
	ArchiveCacheDir string
}

// ResolvePaths computes the PeerPolis directory layout.
// When baseDir is non-empty it is used directly; otherwise $XDG_DATA_HOME/peerpolis
// (or ~/.local/share/peerpolis) is used.
func ResolvePaths(baseDir string) (Paths, error) {
	return ResolvePathsWithOverrides(baseDir, StoragePathOverrides{})
}

// ResolvePathsWithOverrides computes the PeerPolis directory layout, honoring
// explicit absolute storage directory overrides. An empty override keeps the
// default location under <data_dir>/storage.
func ResolvePathsWithOverrides(baseDir string, ov StoragePathOverrides) (Paths, error) {
	dataDir := baseDir
	if dataDir == "" {
		resolved, err := resolveDefaultDataDir()
		if err != nil {
			return Paths{}, err
		}
		dataDir = resolved
	}

	absDataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return Paths{}, fmt.Errorf("resolve absolute data dir %q: %w", dataDir, err)
	}

	identityDir := filepath.Join(absDataDir, "identity")
	dbDir := filepath.Join(absDataDir, "db")
	storageDir := filepath.Join(absDataDir, "storage")
	groupPoolDir := filepath.Join(storageDir, "group_pool")
	streamCacheDir := filepath.Join(storageDir, "stream_cache")
	archiveCacheDir := filepath.Join(storageDir, "archive_cache")
	libraryDir := filepath.Join(absDataDir, "library")

	if ov.GroupPoolDir != "" {
		resolved, err := resolveStorageOverride("storage.pool_dir", ov.GroupPoolDir)
		if err != nil {
			return Paths{}, err
		}
		groupPoolDir = resolved
	}
	if ov.StreamCacheDir != "" {
		resolved, err := resolveStorageOverride("storage.cache_dir", ov.StreamCacheDir)
		if err != nil {
			return Paths{}, err
		}
		streamCacheDir = resolved
	}
	if ov.LibraryDir != "" {
		resolved, err := resolveStorageOverride("storage.library_dir", ov.LibraryDir)
		if err != nil {
			return Paths{}, err
		}
		libraryDir = resolved
	}
	if ov.ArchiveCacheDir != "" {
		resolved, err := resolveStorageOverride("storage.archive_cache_dir", ov.ArchiveCacheDir)
		if err != nil {
			return Paths{}, err
		}
		archiveCacheDir = resolved
	}

	socketPath := resolveDefaultSocketPath(absDataDir, baseDir)

	return Paths{
		DataDir:         absDataDir,
		IdentityDir:     identityDir,
		UserKeyPath:     filepath.Join(identityDir, "user.key.enc"),
		DeviceKeyPath:   filepath.Join(identityDir, "device.key.enc"),
		NodeKeyPath:     filepath.Join(identityDir, "node.key"),
		DeviceCertPath:  filepath.Join(identityDir, "device.cert.pb"),
		DBDir:           dbDir,
		DBPath:          filepath.Join(dbDir, "peerpolis.db"),
		StorageDir:      storageDir,
		ManifestsDir:    filepath.Join(storageDir, "manifests"),
		GroupPoolDir:    groupPoolDir,
		StreamCacheDir:  streamCacheDir,
		ArchiveCacheDir: archiveCacheDir,
		LibraryDir:      libraryDir,
		ToolsDir:        filepath.Join(absDataDir, "tools"),
		ConfigPath:      filepath.Join(absDataDir, "config.toml"),
		GRPCSocketPath:  socketPath,
	}, nil
}

// resolveStorageOverride validates and normalizes one absolute storage path override.
func resolveStorageOverride(key, value string) (string, error) {
	if !filepath.IsAbs(value) {
		return "", fmt.Errorf("%s %q: %w", key, value, errStoragePathNotAbsolute)
	}
	abs, err := filepath.Abs(value)
	if err != nil {
		return "", fmt.Errorf("%s %q: resolve absolute path: %w", key, value, err)
	}
	return abs, nil
}

// StorageOverrides reports the storage directories that differ from the default
// locations under p.DataDir. It is the inverse of ResolvePathsWithOverrides for
// resolved Paths values.
func (p Paths) StorageOverrides() StoragePathOverrides {
	var ov StoragePathOverrides
	if p.GroupPoolDir != "" && p.GroupPoolDir != filepath.Join(p.DataDir, "storage", "group_pool") {
		ov.GroupPoolDir = p.GroupPoolDir
	}
	if p.StreamCacheDir != "" && p.StreamCacheDir != filepath.Join(p.DataDir, "storage", "stream_cache") {
		ov.StreamCacheDir = p.StreamCacheDir
	}
	if p.LibraryDir != "" && p.LibraryDir != filepath.Join(p.DataDir, "library") {
		ov.LibraryDir = p.LibraryDir
	}
	if p.ArchiveCacheDir != "" && p.ArchiveCacheDir != filepath.Join(p.DataDir, "storage", "archive_cache") {
		ov.ArchiveCacheDir = p.ArchiveCacheDir
	}
	return ov
}

// StoragePathOverrides maps the configured storage path overrides onto the
// resolver input. Empty strings mean "use the XDG default".
func (c Config) StoragePathOverrides() StoragePathOverrides {
	return StoragePathOverrides{
		GroupPoolDir:    c.Storage.PoolDir,
		StreamCacheDir:  c.Storage.CacheDir,
		ArchiveCacheDir: c.Storage.ArchiveDir,
		LibraryDir:      c.Storage.LibraryDir,
	}
}

// EnsureDirs creates all required runtime directories with safe permissions.
func (p Paths) EnsureDirs() error {
	dirs := []struct {
		path string
		perm os.FileMode
	}{
		{p.DataDir, 0o750},
		{p.IdentityDir, 0o700},
		{p.DBDir, 0o750},
		{p.StorageDir, 0o750},
		{p.ManifestsDir, 0o750},
		{p.GroupPoolDir, 0o750},
		{p.StreamCacheDir, 0o750},
		{p.ArchiveCacheDir, 0o750},
		{p.LibraryDir, 0o750},
	}

	for _, d := range dirs {
		if err := os.MkdirAll(d.path, d.perm); err != nil {
			return fmt.Errorf("create directory %q: %w", d.path, err)
		}
	}
	return nil
}

// Config represents the daemon TOML configuration file (config.toml).
// ArchiveConfig configures the Milestone 20 external HTTP source engine and
// archive.org provider. The provider is off by default; every network path is
// still subject to the host policy below.
type ArchiveConfig struct {
	Enabled                  bool   `toml:"enabled"`
	DefaultTransport         string `toml:"default_transport"` // torrent|http_file|http_zip|auto
	HTTPFallback             bool   `toml:"http_fallback"`
	SeedTorrentDefault       bool   `toml:"seed_torrent_default"`
	SeedHTTPMatched          bool   `toml:"seed_http_matched"` // M20.1 default true
	MaxConcurrentJobs        int    `toml:"max_concurrent_jobs"`
	MaxConcurrentDownloads   int    `toml:"max_concurrent_downloads"`
	MaxFileBytes             uint64 `toml:"max_file_bytes"`
	MaxAlbumBytes            uint64 `toml:"max_album_bytes"`
	AutoCacheEnabled         bool   `toml:"auto_cache_enabled"`
	AutoCacheMaxTotalBytes   uint64 `toml:"auto_cache_max_total_bytes"`
	AutoCacheMaxAlbumBytes   uint64 `toml:"auto_cache_max_album_bytes"`
	AutoCachePromptOverBytes uint64 `toml:"auto_cache_prompt_over_bytes"`
	CacheMaxBytes            uint64 `toml:"cache_max_bytes"`
	CacheTTLSeconds          uint64 `toml:"cache_ttl_seconds"`
	RequestTimeoutSeconds    uint64 `toml:"request_timeout_seconds"`
	UserAgent                string `toml:"user_agent"`
	// Core M31.1: ranged ZIP member fetching for ZIP-only archive items.
	ZipRangeEnabled        bool              `toml:"zip_range_enabled"`
	ZipRangeBlockBytes     uint64            `toml:"zip_range_block_bytes"`
	ZipRangeCacheBytes     uint64            `toml:"zip_range_cache_bytes"`
	ZipRangeReadaheadBytes uint64            `toml:"zip_range_readahead_bytes"`
	HTTPPolicy             ArchiveHTTPPolicy `toml:"http_policy"`
}

// ArchiveHTTPPolicy is the allowlist/denylist policy for external HTTP hosts,
// redirect targets and torrent webseeds. A literal "*" matches every public
// host; loopback/private/link-local/metadata hosts stay blocked unless
// AllowPrivate is set explicitly (tests/advanced operators only).
type ArchiveHTTPPolicy struct {
	Mode          string   `toml:"mode"` // denylist|allowlist
	Allowlist     []string `toml:"allowlist"`
	Denylist      []string `toml:"denylist"`
	AllowPrivate  bool     `toml:"allow_private"`
	AllowLoopback bool     `toml:"allow_loopback_http"`
}

const (
	DefaultArchiveDefaultTransport         = "torrent"
	DefaultArchiveMaxConcurrentJobs        = 2
	DefaultArchiveMaxConcurrentDownloads   = 4
	DefaultArchiveMaxFileBytes             = 8 * 1024 * 1024 * 1024
	DefaultArchiveMaxAlbumBytes            = 40 * 1024 * 1024 * 1024
	DefaultArchiveAutoCacheMaxTotalBytes   = DefaultLibraryAutoPromoteMaxTotalBytes
	DefaultArchiveAutoCacheMaxAlbumBytes   = 10 * 1024 * 1024 * 1024
	DefaultArchiveAutoCachePromptOverBytes = 2 * 1024 * 1024 * 1024
	DefaultArchiveCacheMaxBytes            = 20 * 1024 * 1024 * 1024
	DefaultArchiveCacheTTLSeconds          = 7 * 24 * 60 * 60
	DefaultArchiveRequestTimeoutSeconds    = 60
	DefaultArchiveHTTPPolicyMode           = "denylist"
	// Core M31.1 ranged ZIP defaults.
	DefaultArchiveZipRangeBlockBytes     uint64 = 64 << 10
	DefaultArchiveZipRangeCacheBytes     uint64 = 8 << 20
	DefaultArchiveZipRangeReadaheadBytes uint64 = 1 << 20
)

// Normalize fills zero values with conservative defaults.
func (c *ArchiveConfig) Normalize() {
	if strings.TrimSpace(c.DefaultTransport) == "" {
		c.DefaultTransport = DefaultArchiveDefaultTransport
	}
	c.DefaultTransport = strings.ToLower(strings.TrimSpace(c.DefaultTransport))
	if c.MaxConcurrentJobs <= 0 {
		c.MaxConcurrentJobs = DefaultArchiveMaxConcurrentJobs
	}
	if c.MaxConcurrentDownloads <= 0 {
		c.MaxConcurrentDownloads = DefaultArchiveMaxConcurrentDownloads
	}
	if c.MaxFileBytes == 0 {
		c.MaxFileBytes = DefaultArchiveMaxFileBytes
	}
	if c.MaxAlbumBytes == 0 {
		c.MaxAlbumBytes = DefaultArchiveMaxAlbumBytes
	}
	if c.AutoCacheMaxTotalBytes == 0 {
		c.AutoCacheMaxTotalBytes = DefaultArchiveAutoCacheMaxTotalBytes
	}
	if c.AutoCacheMaxAlbumBytes == 0 {
		c.AutoCacheMaxAlbumBytes = DefaultArchiveAutoCacheMaxAlbumBytes
	}
	if c.AutoCachePromptOverBytes == 0 {
		c.AutoCachePromptOverBytes = DefaultArchiveAutoCachePromptOverBytes
	}
	if c.CacheMaxBytes == 0 {
		c.CacheMaxBytes = DefaultArchiveCacheMaxBytes
	}
	if c.CacheTTLSeconds == 0 {
		c.CacheTTLSeconds = DefaultArchiveCacheTTLSeconds
	}
	if c.RequestTimeoutSeconds == 0 {
		c.RequestTimeoutSeconds = DefaultArchiveRequestTimeoutSeconds
	}
	if c.ZipRangeBlockBytes == 0 {
		c.ZipRangeBlockBytes = DefaultArchiveZipRangeBlockBytes
	}
	if c.ZipRangeCacheBytes == 0 {
		c.ZipRangeCacheBytes = DefaultArchiveZipRangeCacheBytes
	}
	if c.ZipRangeReadaheadBytes == 0 {
		c.ZipRangeReadaheadBytes = DefaultArchiveZipRangeReadaheadBytes
	}
	c.HTTPPolicy.Normalize()
}

// Normalize fills zero values on the host policy.
func (p *ArchiveHTTPPolicy) Normalize() {
	if strings.TrimSpace(p.Mode) == "" {
		p.Mode = DefaultArchiveHTTPPolicyMode
	}
	p.Mode = strings.ToLower(strings.TrimSpace(p.Mode))
	if len(p.Allowlist) == 0 {
		p.Allowlist = []string{"archive.org", "*.archive.org"}
	}
}

// Validate checks the archive configuration ranges and host-policy vocabularies.
func (c ArchiveConfig) Validate() error {
	if c.ZipRangeBlockBytes < 4<<10 || c.ZipRangeBlockBytes > 1<<20 {
		return fmt.Errorf("archive.zip_range_block_bytes %d: must be between 4096 and 1048576", c.ZipRangeBlockBytes)
	}
	if c.ZipRangeCacheBytes < c.ZipRangeBlockBytes || c.ZipRangeCacheBytes > 64<<20 {
		return fmt.Errorf("archive.zip_range_cache_bytes %d: must be between the block size and 67108864", c.ZipRangeCacheBytes)
	}
	if c.ZipRangeReadaheadBytes > 8<<20 {
		return fmt.Errorf("archive.zip_range_readahead_bytes %d: must be <= 8388608", c.ZipRangeReadaheadBytes)
	}
	switch c.DefaultTransport {
	case "torrent", "http_file", "http_zip", "auto":
	default:
		return fmt.Errorf("archive.default_transport %q: must be torrent, http_file, http_zip or auto", c.DefaultTransport)
	}
	if c.MaxConcurrentJobs > 8 {
		return fmt.Errorf("archive.max_concurrent_jobs %d: maximum 8", c.MaxConcurrentJobs)
	}
	if c.MaxConcurrentDownloads > 32 {
		return fmt.Errorf("archive.max_concurrent_downloads %d: maximum 32", c.MaxConcurrentDownloads)
	}
	if c.MaxAlbumBytes > 1<<40 {
		return fmt.Errorf("archive.max_album_bytes %d: maximum 1 TiB", c.MaxAlbumBytes)
	}
	if c.AutoCacheEnabled && c.AutoCacheMaxAlbumBytes > c.AutoCacheMaxTotalBytes {
		return fmt.Errorf("archive.auto_cache_max_album_bytes must not exceed auto_cache_max_total_bytes")
	}
	if c.HTTPPolicy.Mode != "denylist" && c.HTTPPolicy.Mode != "allowlist" {
		return fmt.Errorf("archive.http_policy.mode %q: must be denylist or allowlist", c.HTTPPolicy.Mode)
	}
	return nil
}

// Config represents the daemon TOML configuration file (config.toml).
type Config struct {
	Listen      ListenConfig      `toml:"listen"`
	Storage     StorageConfig     `toml:"storage"`
	Bandwidth   BandwidthConfig   `toml:"bandwidth"`
	DataPlane   DataPlaneConfig   `toml:"data_plane"`
	Search      SearchConfig      `toml:"search"`
	Network     NetworkConfig     `toml:"network"`
	Transfer    TransferConfig    `toml:"transfer"`
	Seedbox     SeedboxConfig     `toml:"seedbox"`
	Stremio     StremioConfig     `toml:"stremio"`
	Source      SourceConfig      `toml:"source"`
	Archive     ArchiveConfig     `toml:"archive"`
	Library     LibraryConfig     `toml:"library"`
	YouTube     YouTubeConfig     `toml:"youtube"`
	MediaServer MediaServerConfig `toml:"mediaserver"`
	Remote      RemoteConfig      `toml:"remote"`
}

// Normalize fills defaults across all config sections and enforces the
// library-owned auto_cache budget authority onto [archive].
func (c *Config) Normalize() {
	if c.Storage.PerGroupPoolCaps == nil {
		c.Storage.PerGroupPoolCaps = map[string]uint64{}
	}
	c.Network.Normalize()
	c.Transfer.Normalize()
	c.Source.Normalize()
	c.Library.Normalize()
	c.Archive.Normalize()
	c.Archive.AutoCacheMaxTotalBytes = c.Library.AutoPromoteMaxTotalBytes
	c.YouTube.Normalize()
	c.MediaServer.Normalize()
	c.Remote.Normalize()
}

// Validate checks all config sections and cross-section invariants.
func (c Config) Validate() error {
	if err := c.Network.Validate(); err != nil {
		return err
	}
	if err := c.Transfer.Validate(); err != nil {
		return err
	}
	if err := c.Source.Validate(); err != nil {
		return err
	}
	if err := c.Archive.Validate(); err != nil {
		return err
	}
	if err := c.Library.Validate(); err != nil {
		return err
	}
	if err := c.YouTube.Validate(); err != nil {
		return err
	}
	if err := c.MediaServer.Validate(); err != nil {
		return err
	}
	if err := c.Remote.Validate(); err != nil {
		return err
	}
	if c.Archive.AutoCacheEnabled && c.Archive.AutoCacheMaxAlbumBytes > c.Library.AutoPromoteMaxTotalBytes {
		return fmt.Errorf("archive.auto_cache_max_album_bytes %d: must be <= library.auto_promote_max_total_bytes %d",
			c.Archive.AutoCacheMaxAlbumBytes, c.Library.AutoPromoteMaxTotalBytes)
	}
	if c.YouTube.Enabled && c.YouTube.AutoCacheEnabled && c.YouTube.AutoCacheMaxAlbumBytes > c.Library.AutoPromoteMaxTotalBytes {
		return fmt.Errorf("youtube.auto_cache_max_album_bytes %d: must be <= library.auto_promote_max_total_bytes %d",
			c.YouTube.AutoCacheMaxAlbumBytes, c.Library.AutoPromoteMaxTotalBytes)
	}
	return nil
}

// Verified-fill auto-promotion defaults (Milestone 19.1). Conservative bounds; zero
// values in the TOML table normalize to these instead of "unlimited".
const (
	DefaultLibraryAutoPromoteMaxFileBytes   = 2 << 30  // 2 GiB per fill
	DefaultLibraryAutoPromoteMaxAlbumBytes  = 10 << 30 // 10 GiB per release
	DefaultLibraryAutoPromoteMaxTotalBytes  = 20 << 30 // 20 GiB auto_cache budget
	DefaultLibraryAutoPromoteMinFreeBytes   = 2 << 30  // free-space floor after promotion
	DefaultLibraryAutoPromoteMinFreePercent = 5
	DefaultLibraryAutoPromotePinKind        = "auto_cache"
	// DefaultLibraryAuditIntervalSeconds disables the background audit.
	DefaultLibraryAuditIntervalSeconds = 0
	// MinLibraryAuditIntervalSeconds prevents a pathological one-second audit loop.
	MinLibraryAuditIntervalSeconds = 60
	// MaxLibraryAuditIntervalSeconds caps the schedule at seven days.
	MaxLibraryAuditIntervalSeconds = 7 * 24 * 60 * 60
)

// LibraryConfig configures unified-library retention policy. It is intentionally
// separate from [storage] (paths) so policy can evolve without touching roots.
type LibraryConfig struct {
	// AutoPromote promotes verified external/Debrid fills into the library. The
	// default is on (bounded by the caps below); set false for legacy TTL behavior.
	AutoPromote bool `toml:"auto_promote"`
	// AutoPromoteOrigins restricts which data planes may auto-promote.
	AutoPromoteOrigins []string `toml:"auto_promote_origins"`
	// AutoPromoteMaxFileBytes caps one promoted fill.
	AutoPromoteMaxFileBytes uint64 `toml:"auto_promote_max_file_bytes"`
	// AutoPromoteMaxAlbumBytes caps all promoted files of one release.
	AutoPromoteMaxAlbumBytes uint64 `toml:"auto_promote_max_album_bytes"`
	// AutoPromoteMaxTotalBytes bounds total auto_cache bytes; oldest pins are evicted.
	AutoPromoteMaxTotalBytes uint64 `toml:"auto_promote_max_total_bytes"`
	// AutoPromoteMinFreeBytes is the free-space floor kept after a promotion.
	AutoPromoteMinFreeBytes uint64 `toml:"auto_promote_min_free_bytes"`
	// AutoPromoteMinFreePercent additionally keeps this percentage of free space.
	AutoPromoteMinFreePercent uint64 `toml:"auto_promote_min_free_percent"`
	// AutoPromotePinKind is the library pin kind for promoted content (auto_cache).
	AutoPromotePinKind string `toml:"auto_promote_pin_kind"`
	// AuditIntervalSeconds is the [library] background audit cadence. 0 disables the
	// scheduler; a non-zero value must be between 60 and 604800 seconds. Changing it
	// requires a daemon restart.
	AuditIntervalSeconds uint64 `toml:"audit_interval_seconds"`
}

// DefaultLibraryConfig returns the conservative Milestone 19.1 auto-promotion policy.
func DefaultLibraryConfig() LibraryConfig {
	return LibraryConfig{
		AutoPromote:               true,
		AutoPromoteOrigins:        []string{"debrid", "external"},
		AutoPromoteMaxFileBytes:   DefaultLibraryAutoPromoteMaxFileBytes,
		AutoPromoteMaxAlbumBytes:  DefaultLibraryAutoPromoteMaxAlbumBytes,
		AutoPromoteMaxTotalBytes:  DefaultLibraryAutoPromoteMaxTotalBytes,
		AutoPromoteMinFreeBytes:   DefaultLibraryAutoPromoteMinFreeBytes,
		AutoPromoteMinFreePercent: DefaultLibraryAutoPromoteMinFreePercent,
		AutoPromotePinKind:        DefaultLibraryAutoPromotePinKind,
	}
}

// Normalize fills zero values with conservative defaults and canonicalizes origins.
func (c *LibraryConfig) Normalize() {
	if len(c.AutoPromoteOrigins) == 0 {
		c.AutoPromoteOrigins = []string{"debrid", "external"}
	}
	seen := make(map[string]struct{}, len(c.AutoPromoteOrigins))
	out := make([]string, 0, len(c.AutoPromoteOrigins))
	for _, origin := range c.AutoPromoteOrigins {
		origin = strings.ToLower(strings.TrimSpace(origin))
		if origin == "" {
			continue
		}
		if _, ok := seen[origin]; ok {
			continue
		}
		seen[origin] = struct{}{}
		out = append(out, origin)
	}
	sort.Strings(out)
	if len(out) == 0 {
		out = []string{"debrid", "external"}
	}
	c.AutoPromoteOrigins = out
	if c.AutoPromoteMaxFileBytes == 0 {
		c.AutoPromoteMaxFileBytes = DefaultLibraryAutoPromoteMaxFileBytes
	}
	if c.AutoPromoteMaxAlbumBytes == 0 {
		c.AutoPromoteMaxAlbumBytes = DefaultLibraryAutoPromoteMaxAlbumBytes
	}
	if c.AutoPromoteMaxTotalBytes == 0 {
		c.AutoPromoteMaxTotalBytes = DefaultLibraryAutoPromoteMaxTotalBytes
	}
	if c.AutoPromoteMinFreeBytes == 0 {
		c.AutoPromoteMinFreeBytes = DefaultLibraryAutoPromoteMinFreeBytes
	}
	if c.AutoPromoteMinFreePercent == 0 {
		c.AutoPromoteMinFreePercent = DefaultLibraryAutoPromoteMinFreePercent
	}
	c.AutoPromotePinKind = strings.ToLower(strings.TrimSpace(c.AutoPromotePinKind))
	if c.AutoPromotePinKind == "" {
		c.AutoPromotePinKind = DefaultLibraryAutoPromotePinKind
	}
}

// Validate rejects unsupported origins/pin kinds and inconsistent caps.
func (c LibraryConfig) Validate() error {
	for _, origin := range c.AutoPromoteOrigins {
		switch origin {
		case "debrid", "external":
		default:
			return fmt.Errorf("library.auto_promote_origins %q: must be debrid or external", origin)
		}
	}
	if c.AutoPromotePinKind != "" && c.AutoPromotePinKind != DefaultLibraryAutoPromotePinKind {
		return fmt.Errorf("library.auto_promote_pin_kind %q: only %q is supported", c.AutoPromotePinKind, DefaultLibraryAutoPromotePinKind)
	}
	if c.AutoPromoteMinFreePercent > 50 {
		return fmt.Errorf("library.auto_promote_min_free_percent %d: must be <= 50", c.AutoPromoteMinFreePercent)
	}
	if c.AuditIntervalSeconds != 0 &&
		(c.AuditIntervalSeconds < MinLibraryAuditIntervalSeconds || c.AuditIntervalSeconds > MaxLibraryAuditIntervalSeconds) {
		return fmt.Errorf("library.audit_interval_seconds %d: must be 0 or between %d and %d",
			c.AuditIntervalSeconds, MinLibraryAuditIntervalSeconds, MaxLibraryAuditIntervalSeconds)
	}
	if c.AutoPromoteMaxAlbumBytes > 0 && c.AutoPromoteMaxFileBytes > c.AutoPromoteMaxAlbumBytes {
		return fmt.Errorf("library.auto_promote_max_file_bytes %d: must be <= max_album_bytes %d",
			c.AutoPromoteMaxFileBytes, c.AutoPromoteMaxAlbumBytes)
	}
	if c.AutoPromoteMaxTotalBytes > 0 && c.AutoPromoteMaxAlbumBytes > c.AutoPromoteMaxTotalBytes {
		return fmt.Errorf("library.auto_promote_max_album_bytes %d: must be <= max_total_bytes %d",
			c.AutoPromoteMaxAlbumBytes, c.AutoPromoteMaxTotalBytes)
	}
	return nil
}

// StremioConfig configures the opt-in loopback-only Stremio Addon Protocol v3 HTTP bridge.
type StremioConfig struct {
	Enabled bool   `toml:"enabled"`
	Token   string `toml:"token"`
}

// Defaults for the optional Milestone 18 Debrid source role. The role is off by
// default and every provider/key opt-in lives in the client, which owns the key.
const (
	DefaultSourcePolicy                   = "open"
	DefaultSourceMaxFileBytes             = 8 * 1024 * 1024 * 1024
	DefaultSourceMaxConcurrentFills       = 4
	DefaultSourceQueueSize                = 32
	DefaultSourceRequestsPerMinute        = 2
	DefaultSourceMaxRequestsPerDay        = 60
	DefaultSourceDailyBudgetBytes         = 20 * 1024 * 1024 * 1024
	DefaultSourceDailyMaxFills            = 50
	DefaultSourceRetentionSeconds         = 24 * 3600
	DefaultSourceMaxCacheBytes            = 20 * 1024 * 1024 * 1024
	DefaultSourceFillTimeoutSeconds       = 30 * 60
	DefaultSourceVerificationGraceSeconds = 5 * 60
	DefaultSourceHistoryRetentionSeconds  = 7 * 24 * 3600
	DefaultSourceHistoryMaxEntries        = 2000
)

// SourceConfig configures the optional owner-account Debrid source role. The
// Debrid account key never enters the daemon: the local client keeps it, mints
// a link for its own account, and hands the link to the existing
// OpenDebridPublicStream RPC over loopback.
type SourceConfig struct {
	Enabled bool   `toml:"enabled"`
	Policy  string `toml:"policy"` // "open" or "allowlist"
	// Allowlist holds requester UserIDs accepted when Policy == "allowlist".
	Allowlist []string `toml:"allowlist"`
	// MaxFileBytes caps the expected size of a requested file/torrent.
	MaxFileBytes uint64 `toml:"max_file_bytes"`
	// MaxConcurrentFills bounds simultaneous provider-linked fills.
	MaxConcurrentFills int `toml:"max_concurrent_fills"`
	// QueueSize bounds pending source requests.
	QueueSize int `toml:"queue_size"`
	// RequestsPerMinute and MaxRequestsPerDay bound per-requester requests.
	RequestsPerMinute int `toml:"requests_per_minute"`
	MaxRequestsPerDay int `toml:"max_requests_per_day"`
	// DailyBudgetBytes and DailyMaxFills bound provider spend per UTC day.
	DailyBudgetBytes uint64 `toml:"daily_budget_bytes"`
	DailyMaxFills    int    `toml:"daily_max_fills"`
	// RetentionSeconds keeps verified source cache seeding after the last request.
	RetentionSeconds uint64 `toml:"retention_seconds"`
	// MaxCacheBytes bounds the retained source cache.
	MaxCacheBytes uint64 `toml:"max_cache_bytes"`
	// FillTimeoutSeconds bounds the time from accept to verified pieces.
	FillTimeoutSeconds uint64 `toml:"fill_timeout_seconds"`
	// VerificationGraceSeconds bounds how long a completed-but-not-yet-verified
	// Debrid ingest may stay in verifying state before failing UNVERIFIED.
	VerificationGraceSeconds uint64 `toml:"verification_grace_seconds"`
	// HistoryRetentionSeconds and HistoryMaxEntries bound persisted lifecycle
	// history (requester requests + owner fills) shown by ListDebridSourceRequests.
	HistoryRetentionSeconds uint64 `toml:"history_retention_seconds"`
	HistoryMaxEntries       int    `toml:"history_max_entries"`
	// Milestone 18.3 signed discovery. Both default off.
	DiscoverGlobal  bool     `toml:"discover_global"`
	AdvertiseGlobal bool     `toml:"advertise_global"`
	DiscoveryGroups []string `toml:"discovery_groups"`
	AdvertiseGroups []string `toml:"advertise_groups"`
}

// Normalize fills zero values with conservative defaults.
func (c *SourceConfig) Normalize() {
	if strings.TrimSpace(c.Policy) == "" {
		c.Policy = DefaultSourcePolicy
	}
	c.Policy = strings.ToLower(strings.TrimSpace(c.Policy))
	if c.MaxFileBytes == 0 {
		c.MaxFileBytes = DefaultSourceMaxFileBytes
	}
	if c.MaxConcurrentFills <= 0 {
		c.MaxConcurrentFills = DefaultSourceMaxConcurrentFills
	}
	if c.QueueSize <= 0 {
		c.QueueSize = DefaultSourceQueueSize
	}
	if c.RequestsPerMinute <= 0 {
		c.RequestsPerMinute = DefaultSourceRequestsPerMinute
	}
	if c.MaxRequestsPerDay <= 0 {
		c.MaxRequestsPerDay = DefaultSourceMaxRequestsPerDay
	}
	if c.DailyBudgetBytes == 0 {
		c.DailyBudgetBytes = DefaultSourceDailyBudgetBytes
	}
	if c.DailyMaxFills <= 0 {
		c.DailyMaxFills = DefaultSourceDailyMaxFills
	}
	if c.RetentionSeconds == 0 {
		c.RetentionSeconds = DefaultSourceRetentionSeconds
	}
	if c.MaxCacheBytes == 0 {
		c.MaxCacheBytes = DefaultSourceMaxCacheBytes
	}
	if c.FillTimeoutSeconds == 0 {
		c.FillTimeoutSeconds = DefaultSourceFillTimeoutSeconds
	}
	if c.VerificationGraceSeconds == 0 {
		c.VerificationGraceSeconds = DefaultSourceVerificationGraceSeconds
	}
	if c.HistoryRetentionSeconds == 0 {
		c.HistoryRetentionSeconds = DefaultSourceHistoryRetentionSeconds
	}
	if c.HistoryMaxEntries <= 0 {
		c.HistoryMaxEntries = DefaultSourceHistoryMaxEntries
	}
	c.DiscoveryGroups = normalizeSourceGroupIDs(c.DiscoveryGroups)
	c.AdvertiseGroups = normalizeSourceGroupIDs(c.AdvertiseGroups)
}

func normalizeSourceGroupIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
		if len(out) >= 32 {
			break
		}
	}
	return out
}

// Validate checks the normalized source settings.
func (c SourceConfig) Validate() error {
	switch c.Policy {
	case "open", "allowlist":
	default:
		return fmt.Errorf("source.policy: invalid value %q (expected open or allowlist)", c.Policy)
	}
	for _, id := range c.Allowlist {
		if strings.TrimSpace(id) == "" {
			return fmt.Errorf("source.allowlist: empty user_id entry")
		}
	}
	if c.MaxConcurrentFills < 1 || c.MaxConcurrentFills > 64 {
		return fmt.Errorf("source.max_concurrent_fills: %d out of range (1..64)", c.MaxConcurrentFills)
	}
	if c.QueueSize < 1 || c.QueueSize > 4096 {
		return fmt.Errorf("source.queue_size: %d out of range (1..4096)", c.QueueSize)
	}
	if c.RequestsPerMinute < 1 || c.RequestsPerMinute > 600 {
		return fmt.Errorf("source.requests_per_minute: %d out of range (1..600)", c.RequestsPerMinute)
	}
	if c.MaxRequestsPerDay < 1 || c.MaxRequestsPerDay > 100000 {
		return fmt.Errorf("source.max_requests_per_day: %d out of range (1..100000)", c.MaxRequestsPerDay)
	}
	if c.DailyMaxFills < 1 || c.DailyMaxFills > 100000 {
		return fmt.Errorf("source.daily_max_fills: %d out of range (1..100000)", c.DailyMaxFills)
	}
	if c.MaxFileBytes < 1024*1024 {
		return fmt.Errorf("source.max_file_bytes: %d too small", c.MaxFileBytes)
	}
	if c.RetentionSeconds < 60 || c.RetentionSeconds > 30*24*3600 {
		return fmt.Errorf("source.retention_seconds: %d out of range (60..2592000)", c.RetentionSeconds)
	}
	if c.MaxCacheBytes < 1024*1024 {
		return fmt.Errorf("source.max_cache_bytes: %d too small", c.MaxCacheBytes)
	}
	if c.FillTimeoutSeconds < 60 || c.FillTimeoutSeconds > 6*3600 {
		return fmt.Errorf("source.fill_timeout_seconds: %d out of range (60..21600)", c.FillTimeoutSeconds)
	}
	if c.VerificationGraceSeconds < 1 || c.VerificationGraceSeconds > 6*3600 {
		return fmt.Errorf("source.verification_grace_seconds: %d out of range (1..21600)", c.VerificationGraceSeconds)
	}
	if c.HistoryRetentionSeconds < 60 || c.HistoryRetentionSeconds > 90*24*3600 {
		return fmt.Errorf("source.history_retention_seconds: %d out of range (60..7776000)", c.HistoryRetentionSeconds)
	}
	if c.HistoryMaxEntries < 1 || c.HistoryMaxEntries > 100000 {
		return fmt.Errorf("source.history_max_entries: %d out of range (1..100000)", c.HistoryMaxEntries)
	}
	return nil
}

// NetworkConfig configures NAT traversal relays, DHT bootstrap peers, optional
// loopback metrics, and Milestone 16 port mapping.
// ProxyConfig configures the Core M33 SOCKS5/HTTP egress proxy. Off by default:
// a daemon with proxy.enabled=false behaves exactly as it did before M33.
type ProxyConfig struct {
	// Enabled decides client/transport construction, so changing it requires a restart.
	Enabled bool `toml:"enabled"`
	// URL is socks5://, socks5h:// or http://. Inline credentials are rejected.
	URL string `toml:"url"`
	// Username is the proxy account name (not a secret).
	Username string `toml:"username"`
	// PasswordFile is a 0600 file whose first line is the proxy password. It is
	// the only at-rest credential and it is never logged or returned by an RPC.
	PasswordFile string `toml:"password_file"`
	// KillSwitch makes proxy unavailability fail closed on every plane.
	KillSwitch bool `toml:"kill_switch"`
	// AutoRecover re-arms automatically after a successful health probe.
	AutoRecover bool `toml:"auto_recover"`
	// DisableIPv6Targets refuses IPv6 peer targets (recommended with an IPv4 proxy).
	DisableIPv6Targets bool `toml:"disable_ipv6_targets"`
	// AllowInbound keeps UPnP/NAT-PMP port mapping enabled while proxied.
	AllowInbound             bool   `toml:"allow_inbound"`
	HealthIntervalSeconds    uint32 `toml:"health_interval_seconds"`
	HealthTimeoutSeconds     uint32 `toml:"health_timeout_seconds"`
	FailureThreshold         uint32 `toml:"failure_threshold"`
	RecoverBackoffMaxSeconds uint32 `toml:"recover_backoff_max_seconds"`
	ProbeTarget              string `toml:"probe_target"`
}

// IPFilterConfig configures the Core M33 CIDR allow/deny filter.
type IPFilterConfig struct {
	// Mode is off (default), deny, or allow.
	Mode string `toml:"mode"`
	// CIDRs is an inline prefix list.
	CIDRs []string `toml:"cidrs"`
	// File is an optional CIDR file (one prefix per line, '#' comments).
	File string `toml:"file"`
	// ReloadSeconds re-reads File on a cadence; 0 = manual reload only.
	ReloadSeconds uint32 `toml:"reload_seconds"`
}

// TransferLimitsConfig configures the Core M33 per-transfer/per-peer/per-plane caps.
// Every value is 0 (unlimited) by default and, when non-zero, must respect the
// 16 KiB/s upload floor.
type TransferLimitsConfig struct {
	PerTransferUploadBps   uint64 `toml:"per_transfer_upload_bps"`
	PerTransferDownloadBps uint64 `toml:"per_transfer_download_bps"`
	PerPeerUploadBps       uint64 `toml:"per_peer_upload_bps"`
	PerPeerDownloadBps     uint64 `toml:"per_peer_download_bps"`
	PrivateUploadBps       uint64 `toml:"private_upload_bps"`
	PrivateDownloadBps     uint64 `toml:"private_download_bps"`
	PublicUploadBps        uint64 `toml:"public_upload_bps"`
	PublicDownloadBps      uint64 `toml:"public_download_bps"`
}

// OpenQueueConfig configures the Core M33 bounded wait for the M28.3 open cap.
type OpenQueueConfig struct {
	MaxWaitMS uint32 `toml:"max_wait_ms"`
	MaxDepth  uint32 `toml:"max_depth"`
}

// SeedGoalsConfig configures the Core M33 session seed ratio/time goals.
type SeedGoalsConfig struct {
	Enabled     bool    `toml:"enabled"`
	Mode        string  `toml:"mode"`
	Ratio       float64 `toml:"ratio"`
	TimeSeconds uint64  `toml:"time_seconds"`
}

// TransferConfig groups the Core M33 transfer-governance settings.
type TransferConfig struct {
	Limits    TransferLimitsConfig `toml:"limits"`
	OpenQueue OpenQueueConfig      `toml:"open_queue"`
	SeedGoals SeedGoalsConfig      `toml:"seed_goals"`
}

type NetworkConfig struct {
	// IPPreference shapes listen/announce/dial address families: "auto"
	// (default), "ipv4" or "ipv6". Restart-only.
	IPPreference   string   `toml:"ip_preference"`
	RelayAddrs     []string `toml:"relay_addrs"`
	BootstrapPeers []string `toml:"bootstrap_peers"`
	MetricsAddr    string   `toml:"metrics_addr"`
	// PortMapping selects the optional UPnP-IGD / NAT-PMP mapping strategy:
	// "auto" (default), "upnp", "natpmp", or "off". It is forced off by
	// --disable-nat and by forced-private reachability.
	PortMapping string `toml:"port_mapping"`
	// PortMappingLeaseSeconds is the requested mapping lease (default 3600,
	// valid 60..86400; 0 = default). Gateways may report a shorter lifetime.
	PortMappingLeaseSeconds int `toml:"port_mapping_lease_seconds"`
	// Core M33 egress controls.
	Proxy  ProxyConfig    `toml:"proxy"`
	Filter IPFilterConfig `toml:"filter"`
}

const (
	// IPPreferenceAuto, IPPreferenceIPv4 and IPPreferenceIPv6 are the accepted
	// network.ip_preference values.
	IPPreferenceAuto = "auto"
	IPPreferenceIPv4 = "ipv4"
	IPPreferenceIPv6 = "ipv6"
	// DefaultPortMappingMode is the baseline mapping strategy.
	DefaultPortMappingMode = "auto"
	// DefaultPortMappingLeaseSeconds is the baseline requested lease.
	DefaultPortMappingLeaseSeconds = 3600
	// MinPortMappingLeaseSeconds is the smallest accepted configured lease.
	MinPortMappingLeaseSeconds = 60
	// MaxPortMappingLeaseSeconds is the largest accepted configured lease.
	MaxPortMappingLeaseSeconds = 86400
)

// Normalize trims and lowercases the mapping mode (empty = auto) and maps a
// zero lease to the default. It also applies the Core M33 proxy/filter defaults.
func (c *NetworkConfig) Normalize() {
	c.IPPreference = strings.ToLower(strings.TrimSpace(c.IPPreference))
	if c.IPPreference == "" {
		c.IPPreference = IPPreferenceAuto
	}
	mode := strings.ToLower(strings.TrimSpace(c.PortMapping))
	if mode == "" {
		mode = DefaultPortMappingMode
	}
	c.PortMapping = mode
	if c.PortMappingLeaseSeconds == 0 {
		c.PortMappingLeaseSeconds = DefaultPortMappingLeaseSeconds
	}
	c.Proxy.Normalize()
	c.Filter.Normalize()
}

// Normalize applies the Core M33 proxy defaults.
func (c *ProxyConfig) Normalize() {
	c.URL = strings.TrimSpace(c.URL)
	c.Username = strings.TrimSpace(c.Username)
	c.PasswordFile = strings.TrimSpace(c.PasswordFile)
	c.ProbeTarget = strings.TrimSpace(c.ProbeTarget)
	if c.HealthIntervalSeconds == 0 {
		c.HealthIntervalSeconds = DefaultProxyHealthIntervalSeconds
	}
	if c.HealthTimeoutSeconds == 0 {
		c.HealthTimeoutSeconds = DefaultProxyHealthTimeoutSeconds
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = DefaultProxyFailureThreshold
	}
	if c.RecoverBackoffMaxSeconds == 0 {
		c.RecoverBackoffMaxSeconds = DefaultProxyRecoverBackoffSeconds
	}
}

// Normalize applies the Core M33 filter defaults.
func (c *IPFilterConfig) Normalize() {
	mode, err := ppnet.ParseFilterMode(c.Mode)
	if err != nil {
		// Keep the raw value so Validate reports the actionable error.
		c.Mode = strings.ToLower(strings.TrimSpace(c.Mode))
		return
	}
	c.Mode = string(mode)
	c.File = strings.TrimSpace(c.File)
}

// Normalize applies the Core M33 transfer-governance defaults.
func (c *TransferConfig) Normalize() {
	if c.OpenQueue.MaxWaitMS == 0 {
		c.OpenQueue.MaxWaitMS = DefaultOpenQueueMaxWaitMS
	}
	if c.OpenQueue.MaxDepth == 0 {
		c.OpenQueue.MaxDepth = DefaultOpenQueueMaxDepth
	}
	mode := strings.ToLower(strings.TrimSpace(c.SeedGoals.Mode))
	if mode == "" {
		mode = "either"
	}
	c.SeedGoals.Mode = mode
}

// Validate checks the normalized network settings.
func (c NetworkConfig) Validate() error {
	switch c.IPPreference {
	case "", IPPreferenceAuto, IPPreferenceIPv4, IPPreferenceIPv6:
	default:
		return fmt.Errorf("network.ip_preference must be auto, ipv4 or ipv6 (got %q)", c.IPPreference)
	}
	switch c.PortMapping {
	case "auto", "upnp", "natpmp", "off":
	default:
		return fmt.Errorf("network.port_mapping: invalid value %q (expected auto, upnp, natpmp, or off)", c.PortMapping)
	}
	if c.PortMappingLeaseSeconds < MinPortMappingLeaseSeconds || c.PortMappingLeaseSeconds > MaxPortMappingLeaseSeconds {
		return fmt.Errorf("network.port_mapping_lease_seconds: %d out of range (expected 0 or %d..%d)",
			c.PortMappingLeaseSeconds, MinPortMappingLeaseSeconds, MaxPortMappingLeaseSeconds)
	}
	if err := c.Proxy.Validate(); err != nil {
		return err
	}
	return c.Filter.Validate()
}

// Validate checks the Core M33 proxy settings and their cross-field invariants.
func (c ProxyConfig) Validate() error {
	if c.FailureThreshold > MaxProxyFailureThreshold {
		return fmt.Errorf("network.proxy.failure_threshold: %d out of range (expected 1..%d)", c.FailureThreshold, MaxProxyFailureThreshold)
	}
	if c.HealthIntervalSeconds < MinProxyHealthIntervalSeconds || c.HealthIntervalSeconds > MaxProxyHealthIntervalSeconds {
		return fmt.Errorf("network.proxy.health_interval_seconds: %d out of range (expected %d..%d)",
			c.HealthIntervalSeconds, MinProxyHealthIntervalSeconds, MaxProxyHealthIntervalSeconds)
	}
	if c.HealthTimeoutSeconds < MinProxyHealthTimeoutSeconds || c.HealthTimeoutSeconds > MaxProxyHealthTimeoutSeconds {
		return fmt.Errorf("network.proxy.health_timeout_seconds: %d out of range (expected %d..%d)",
			c.HealthTimeoutSeconds, MinProxyHealthTimeoutSeconds, MaxProxyHealthTimeoutSeconds)
	}
	if c.RecoverBackoffMaxSeconds < c.HealthIntervalSeconds {
		return fmt.Errorf("network.proxy.recover_backoff_max_seconds: %d must be >= health_interval_seconds (%d)",
			c.RecoverBackoffMaxSeconds, c.HealthIntervalSeconds)
	}
	if !c.Enabled {
		if c.KillSwitch {
			return errors.New("network.proxy.kill_switch: requires network.proxy.enabled=true")
		}
		if c.URL != "" {
			return errors.New("network.proxy.url: set only when network.proxy.enabled=true")
		}
		if c.PasswordFile != "" {
			return errors.New("network.proxy.password_file: set only when network.proxy.enabled=true")
		}
		return nil
	}
	if _, _, err := ppnet.ParseProxyURL(c.URL); err != nil {
		return fmt.Errorf("network.proxy.url: %w", err)
	}
	if c.PasswordFile != "" {
		info, err := os.Stat(c.PasswordFile)
		if err != nil {
			return fmt.Errorf("network.proxy.password_file: %w", err)
		}
		if info.Mode().Perm()&0o077 != 0 {
			return fmt.Errorf("network.proxy.password_file: %q must not be group/world readable (chmod 600)", c.PasswordFile)
		}
	}
	return nil
}

// Validate checks the Core M33 CIDR filter settings. An unparsable list or file
// is a hard error: a daemon must never start with a filter it cannot enforce.
func (c IPFilterConfig) Validate() error {
	mode, err := ppnet.ParseFilterMode(c.Mode)
	if err != nil {
		return fmt.Errorf("network.filter.mode: %w", err)
	}
	if c.ReloadSeconds > MaxFilterReloadSeconds {
		return fmt.Errorf("network.filter.reload_seconds: %d out of range (expected 0..%d)", c.ReloadSeconds, MaxFilterReloadSeconds)
	}
	prefixes, err := ppnet.ParseCIDRs(c.CIDRs)
	if err != nil {
		return fmt.Errorf("network.filter.cidrs: %w", err)
	}
	if c.File != "" {
		filePrefixes, ferr := ppnet.LoadCIDRFile(c.File)
		if ferr != nil {
			return fmt.Errorf("network.filter.file: %w", ferr)
		}
		prefixes = append(prefixes, filePrefixes...)
	}
	if mode != ppnet.FilterOff && len(prefixes) == 0 {
		return fmt.Errorf("network.filter: mode %q needs at least one CIDR or a file", mode)
	}
	return nil
}

// Validate checks the Core M33 transfer-governance settings.
func (c TransferConfig) Validate() error {
	limits := ppnet.Policy{
		Planes: map[string]ppnet.Spec{
			ppnet.PlanePrivate: {UploadBps: c.Limits.PrivateUploadBps, DownloadBps: c.Limits.PrivateDownloadBps},
			ppnet.PlanePublic:  {UploadBps: c.Limits.PublicUploadBps, DownloadBps: c.Limits.PublicDownloadBps},
		},
		PerTransfer: ppnet.Spec{UploadBps: c.Limits.PerTransferUploadBps, DownloadBps: c.Limits.PerTransferDownloadBps},
		PerPeer:     ppnet.Spec{UploadBps: c.Limits.PerPeerUploadBps, DownloadBps: c.Limits.PerPeerDownloadBps},
	}
	if err := limits.Validate(); err != nil {
		return fmt.Errorf("transfer.limits: %w", err)
	}
	if c.OpenQueue.MaxWaitMS > MaxOpenQueueMaxWaitMS {
		return fmt.Errorf("transfer.open_queue.max_wait_ms: %d out of range (expected 0..%d)", c.OpenQueue.MaxWaitMS, MaxOpenQueueMaxWaitMS)
	}
	if c.OpenQueue.MaxDepth == 0 || c.OpenQueue.MaxDepth > MaxOpenQueueMaxDepth {
		return fmt.Errorf("transfer.open_queue.max_depth: %d out of range (expected 1..%d)", c.OpenQueue.MaxDepth, MaxOpenQueueMaxDepth)
	}
	switch c.SeedGoals.Mode {
	case "ratio", "time", "either", "both":
	default:
		return fmt.Errorf("transfer.seed_goals.mode: invalid value %q (expected ratio, time, either, or both)", c.SeedGoals.Mode)
	}
	if c.SeedGoals.Ratio < 0 {
		return fmt.Errorf("transfer.seed_goals.ratio: %v must be >= 0", c.SeedGoals.Ratio)
	}
	if c.SeedGoals.Enabled && c.SeedGoals.Ratio <= 0 && c.SeedGoals.TimeSeconds == 0 {
		return errors.New("transfer.seed_goals: enabled requires ratio > 0 or time_seconds > 0")
	}
	if c.SeedGoals.Enabled && c.SeedGoals.Mode == "both" && (c.SeedGoals.Ratio <= 0 || c.SeedGoals.TimeSeconds == 0) {
		return errors.New("transfer.seed_goals: mode both requires ratio > 0 and time_seconds > 0")
	}
	return nil
}

// SeedboxConfig configures 24/7 headless seedbox defaults and background storage hygiene cadences.
type SeedboxConfig struct {
	Headless                 bool   `toml:"headless"`
	ProactiveSeedConcurrency int    `toml:"proactive_seed_concurrency"`
	GCIntervalSeconds        uint64 `toml:"gc_interval_seconds"`
	AuditIntervalSeconds     uint64 `toml:"audit_interval_seconds"`
}

// BandwidthWindowConfig defines a TOML-serializable scheduled bandwidth window.
type BandwidthWindowConfig struct {
	DaysOfWeek  []uint32 `toml:"days_of_week"`
	StartMinute uint32   `toml:"start_minute"`
	EndMinute   uint32   `toml:"end_minute"`
	UseUTC      bool     `toml:"use_utc"`
	UploadBps   uint64   `toml:"upload_bps"`
	DownloadBps uint64   `toml:"download_bps"`
	Label       string   `toml:"label"`
}

// SearchConfig configures federated Ultrapeer search routing for Public and large groups.
type SearchConfig struct {
	IsUltrapeer             bool     `toml:"is_ultrapeer"`
	UltrapeerBootstrapAddrs []string `toml:"ultrapeer_bootstrap_addrs"`
	LargeGroupPeerThreshold int      `toml:"large_group_peer_threshold"`
	QueryTTL                uint32   `toml:"query_ttl"`
}

// DataPlaneConfig configures the dual-client BitTorrent v2 Data Plane (privateClient + publicClient).
type DataPlaneConfig struct {
	PrivateDirectAddr    string `toml:"private_direct_addr"`
	PublicListenAddr     string `toml:"public_listen_addr"`
	EnablePublicDHT      bool   `toml:"enable_public_dht"`
	EnablePublicTrackers bool   `toml:"enable_public_trackers"`
	EnablePublicPEX      bool   `toml:"enable_public_pex"`
	// ExtraTrackers is an optional operator-supplied fallback list for external public
	// swarms. It is empty by default and is applied only when an external request supplies
	// no trackers and no locally cached metainfo is available. It is never used for group
	// or ISOLATED swarms, never returned by InspectExternalTorrent, and never logged.
	// Userinfo is rejected; allowed schemes are http, https, and udp.
	ExtraTrackers []string `toml:"extra_trackers,omitempty"`
	// AllowLoopbackDebridHTTP permits plain http:// Debrid sources only for 127.0.0.1/::1/localhost.
	// It exists for hermetic httptest-based verification; production Debrid sources must use https.
	AllowLoopbackDebridHTTP bool `toml:"allow_loopback_debrid_http"`
}

// ListenConfig configures Control Plane, gRPC IPC, and HTTP streaming bindings.
type ListenConfig struct {
	P2PAddrs           []string `toml:"p2p_addrs"`
	GRPCAddr           string   `toml:"grpc_addr"`
	HTTPStreamAddr     string   `toml:"http_stream_addr"`
	AllowedCORSOrigins []string `toml:"allowed_cors_origins"`
}

// StorageConfig configures collective storage pool caps and ephemeral stream caching.
type StorageConfig struct {
	DefaultPoolCapBytes   uint64            `toml:"default_pool_cap_bytes"`
	StreamCacheMaxBytes   uint64            `toml:"stream_cache_max_bytes"`
	StreamCacheTTLSeconds uint64            `toml:"stream_cache_ttl_seconds"`
	PerGroupPoolCaps      map[string]uint64 `toml:"per_group_pool_caps"`
	// PoolDir overrides the collective storage pool directory. When empty it
	// defaults to <data_dir>/storage/group_pool and must be an absolute path.
	PoolDir string `toml:"pool_dir"`
	// CacheDir overrides the ephemeral stream cache directory. When empty it
	// defaults to <data_dir>/storage/stream_cache and must be an absolute path.
	CacheDir string `toml:"cache_dir"`
	// LibraryDir overrides the unified content library root. When empty it
	// defaults to <data_dir>/library and must be an absolute path.
	LibraryDir string `toml:"library_dir"`
	// ArchiveDir overrides the durable archive HTTP cache. When empty it
	// defaults to <data_dir>/storage/archive_cache and must be an absolute path.
	ArchiveDir string `toml:"archive_cache_dir"`
}

// BandwidthConfig configures optional upload/download rate limits (0 = unlimited) and schedule windows.
type BandwidthConfig struct {
	MaxUploadBytesPerSec   uint64                  `toml:"max_upload_bytes_per_sec"`
	MaxDownloadBytesPerSec uint64                  `toml:"max_download_bytes_per_sec"`
	Schedules              []BandwidthWindowConfig `toml:"schedules"`
}

// DefaultConfig returns sensible baseline daemon defaults.
func DefaultConfig() Config {
	return Config{
		Listen: ListenConfig{
			P2PAddrs: []string{
				"/ip4/0.0.0.0/udp/0/quic-v1",
				"/ip4/0.0.0.0/tcp/0",
			},
			GRPCAddr:       DefaultGRPCAddr,
			HTTPStreamAddr: DefaultHTTPStreamAddr,
		},
		Storage: StorageConfig{
			DefaultPoolCapBytes:   0,
			StreamCacheMaxBytes:   DefaultStreamCacheMaxBytes,
			StreamCacheTTLSeconds: DefaultStreamCacheTTLSeconds,
			PerGroupPoolCaps:      map[string]uint64{},
		},
		Bandwidth: BandwidthConfig{
			MaxUploadBytesPerSec:   0,
			MaxDownloadBytesPerSec: 0,
		},
		Network: NetworkConfig{
			IPPreference:            IPPreferenceAuto,
			PortMapping:             DefaultPortMappingMode,
			PortMappingLeaseSeconds: DefaultPortMappingLeaseSeconds,
			Proxy: ProxyConfig{
				AutoRecover:              true,
				DisableIPv6Targets:       true,
				HealthIntervalSeconds:    DefaultProxyHealthIntervalSeconds,
				HealthTimeoutSeconds:     DefaultProxyHealthTimeoutSeconds,
				FailureThreshold:         DefaultProxyFailureThreshold,
				RecoverBackoffMaxSeconds: DefaultProxyRecoverBackoffSeconds,
			},
			Filter: IPFilterConfig{Mode: string(ppnet.FilterOff)},
		},
		Transfer: TransferConfig{
			OpenQueue: OpenQueueConfig{MaxWaitMS: DefaultOpenQueueMaxWaitMS, MaxDepth: DefaultOpenQueueMaxDepth},
			SeedGoals: SeedGoalsConfig{Mode: "either"},
		},
		DataPlane: DataPlaneConfig{
			PrivateDirectAddr:    "0.0.0.0:0",
			PublicListenAddr:     ":0",
			EnablePublicDHT:      true,
			EnablePublicTrackers: true,
			EnablePublicPEX:      true,
		},
		Search: SearchConfig{
			IsUltrapeer:             false,
			UltrapeerBootstrapAddrs: []string{},
			LargeGroupPeerThreshold: DefaultLargeGroupPeerThreshold,
			QueryTTL:                DefaultUltrapeerQueryTTL,
		},
		Source: SourceConfig{
			Enabled:            false,
			Policy:             DefaultSourcePolicy,
			Allowlist:          []string{},
			MaxFileBytes:       DefaultSourceMaxFileBytes,
			MaxConcurrentFills: DefaultSourceMaxConcurrentFills,
			QueueSize:          DefaultSourceQueueSize,
			RequestsPerMinute:  DefaultSourceRequestsPerMinute,
			MaxRequestsPerDay:  DefaultSourceMaxRequestsPerDay,
			DailyBudgetBytes:   DefaultSourceDailyBudgetBytes,
			DailyMaxFills:      DefaultSourceDailyMaxFills,
			RetentionSeconds:   DefaultSourceRetentionSeconds,
			MaxCacheBytes:      DefaultSourceMaxCacheBytes,
			FillTimeoutSeconds: DefaultSourceFillTimeoutSeconds,
		},
		Library:     DefaultLibraryConfig(),
		YouTube:     DefaultYouTubeConfig(),
		MediaServer: DefaultMediaServerConfig(),
		Archive: ArchiveConfig{
			Enabled:                  false,
			DefaultTransport:         DefaultArchiveDefaultTransport,
			HTTPFallback:             true,
			SeedTorrentDefault:       true,
			SeedHTTPMatched:          false, // M20.1 changes the default to true
			MaxConcurrentJobs:        DefaultArchiveMaxConcurrentJobs,
			MaxConcurrentDownloads:   DefaultArchiveMaxConcurrentDownloads,
			MaxFileBytes:             DefaultArchiveMaxFileBytes,
			MaxAlbumBytes:            DefaultArchiveMaxAlbumBytes,
			AutoCacheEnabled:         false,
			AutoCacheMaxTotalBytes:   DefaultArchiveAutoCacheMaxTotalBytes,
			AutoCacheMaxAlbumBytes:   DefaultArchiveAutoCacheMaxAlbumBytes,
			AutoCachePromptOverBytes: DefaultArchiveAutoCachePromptOverBytes,
			CacheMaxBytes:            DefaultArchiveCacheMaxBytes,
			CacheTTLSeconds:          DefaultArchiveCacheTTLSeconds,
			RequestTimeoutSeconds:    DefaultArchiveRequestTimeoutSeconds,
			ZipRangeEnabled:          true,
			ZipRangeBlockBytes:       DefaultArchiveZipRangeBlockBytes,
			ZipRangeCacheBytes:       DefaultArchiveZipRangeCacheBytes,
			ZipRangeReadaheadBytes:   DefaultArchiveZipRangeReadaheadBytes,
			HTTPPolicy: ArchiveHTTPPolicy{
				Mode:      DefaultArchiveHTTPPolicyMode,
				Allowlist: []string{"archive.org", "*.archive.org"},
				Denylist:  []string{},
			},
		},
	}
}

// Load reads a TOML config file overlaid onto DefaultConfig.
// If the file does not exist, DefaultConfig is returned without error.
func Load(path string) (Config, error) {
	cfg := DefaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			cfg.Normalize()
			return cfg, nil
		}
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}

	md, err := toml.Decode(string(data), &cfg)
	if err != nil {
		return Config{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	// Adopt a legacy [archive].auto_cache_max_total_bytes only when
	// [library].auto_promote_max_total_bytes is absent from TOML.
	if !md.IsDefined("library", "auto_promote_max_total_bytes") &&
		md.IsDefined("archive", "auto_cache_max_total_bytes") &&
		cfg.Archive.AutoCacheMaxTotalBytes > 0 {
		cfg.Library.AutoPromoteMaxTotalBytes = cfg.Archive.AutoCacheMaxTotalBytes
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	return cfg, nil
}

// Save writes cfg to path atomically via a temporary file and rename.
func Save(path string, cfg Config) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("create config dir %q: %w", dir, err)
	}

	var buf bytes.Buffer
	if err := toml.NewEncoder(&buf).Encode(cfg); err != nil {
		return fmt.Errorf("encode config: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".config-*.toml.tmp")
	if err != nil {
		return fmt.Errorf("create temp config file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp config file: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp config file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp config file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp config to %q: %w", path, err)
	}
	cleanup = false
	return nil
}

// StoragePathPatch describes an incremental edit of the [storage] table in a
// config.toml file. A nil field leaves the corresponding key unchanged; a
// non-nil field replaces the value with a TOML basic string.
type StoragePathPatch struct {
	PoolDir    *string
	CacheDir   *string
	LibraryDir *string
}

// ReadStoragePathsFile reads the storage path overrides from the config file at
// path. A missing file yields the zero value and no error.
func ReadStoragePathsFile(path string) (StoragePathOverrides, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return StoragePathOverrides{}, nil
		}
		return StoragePathOverrides{}, fmt.Errorf("read config %q: %w", path, err)
	}

	var doc struct {
		Storage struct {
			PoolDir    string `toml:"pool_dir"`
			CacheDir   string `toml:"cache_dir"`
			LibraryDir string `toml:"library_dir"`
		} `toml:"storage"`
	}
	if _, err := toml.Decode(string(data), &doc); err != nil {
		return StoragePathOverrides{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	return StoragePathOverrides{
		GroupPoolDir:   doc.Storage.PoolDir,
		StreamCacheDir: doc.Storage.CacheDir,
		LibraryDir:     doc.Storage.LibraryDir,
	}, nil
}

// PatchStoragePathsFile applies patch to the top-level [storage] table of the
// TOML file at path without re-encoding the document. Every byte outside the
// targeted keys (comments, blank lines, key order, unknown tables,
// array-of-tables headers, CRLF terminators, and the presence or absence of a
// trailing newline) is preserved verbatim.
//
// When the file exists the pre-image is written to path+".bak" and the patched
// document is written to a same-mode temporary file that is fsynced and renamed
// into place atomically; on error the original file is left untouched. When the
// file does not exist it is created with mode 0600 and parent directories with
// mode 0750. A patch with both fields nil is a no-op.
func PatchStoragePathsFile(path string, patch StoragePathPatch) error {
	if patch.PoolDir == nil && patch.CacheDir == nil && patch.LibraryDir == nil {
		return nil
	}

	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}

	patchedLines, err := patchStoragePathsLines(splitConfigLines(preImage), patch)
	if err != nil {
		return err
	}
	patched := joinConfigLines(patchedLines)

	if !exists {
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create config dir %q: %w", dir, err)
		}
		if err := os.WriteFile(path, patched, 0o600); err != nil {
			return fmt.Errorf("write config %q: %w", path, err)
		}
		return nil
	}
	return writeConfigFileAtomic(path, patched, preImage, mode)
}

// configLine is one physical line of a TOML document plus its original line
// terminator, so byte-preserving patches can reassemble the document exactly.
type configLine struct {
	text string
	eol  string
}

// splitConfigLines splits data into physical lines while retaining each line's
// terminator ("\n", "\r\n", or "" for a final unterminated line).
func splitConfigLines(data []byte) []configLine {
	var lines []configLine
	for i := 0; i < len(data); {
		j := bytes.IndexByte(data[i:], '\n')
		if j < 0 {
			lines = append(lines, configLine{text: string(data[i:])})
			break
		}
		text := string(data[i : i+j])
		eol := "\n"
		if strings.HasSuffix(text, "\r") {
			text = strings.TrimSuffix(text, "\r")
			eol = "\r\n"
		}
		lines = append(lines, configLine{text: text, eol: eol})
		i += j + 1
	}
	return lines
}

// joinConfigLines reassembles lines into the original byte representation.
func joinConfigLines(lines []configLine) []byte {
	var buf strings.Builder
	for _, ln := range lines {
		buf.WriteString(ln.text)
		buf.WriteString(ln.eol)
	}
	return []byte(buf.String())
}

// preferredLineEnding returns the first line terminator used by the document,
// defaulting to "\n" for empty or unterminated files.
func preferredLineEnding(lines []configLine) string {
	for _, ln := range lines {
		if ln.eol != "" {
			return ln.eol
		}
	}
	return "\n"
}

// appendLinesAtEnd appends text lines, preserving the original document's
// trailing-newline presence: when the final existing line is unterminated the
// appended block is separated by eol but the file still ends without a newline.
func appendLinesAtEnd(lines []configLine, texts []string, eol string) []configLine {
	if len(texts) == 0 {
		return lines
	}
	noTrailingNewline := len(lines) > 0 && lines[len(lines)-1].eol == ""
	if noTrailingNewline {
		lines[len(lines)-1].eol = eol
	}
	for i, text := range texts {
		ln := configLine{text: text, eol: eol}
		if noTrailingNewline && i == len(texts)-1 {
			ln.eol = ""
		}
		lines = append(lines, ln)
	}
	return lines
}

// quoteTOMLString renders s as a TOML basic string, escaping backslashes and
// double quotes.
func quoteTOMLString(s string) string {
	escaped := strings.ReplaceAll(s, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

// patchStoragePathsLines rewrites the [storage] table in lines, returning the
// patched physical lines. Unrelated content is never re-encoded.
func patchStoragePathsLines(lines []configLine, patch StoragePathPatch) ([]configLine, error) {
	states := make([]tomlMultilineState, len(lines))
	state := tomlMultilineNone
	for i := range lines {
		states[i] = state
		state = scanMultilineState(lines[i].text, state)
	}

	eol := preferredLineEnding(lines)
	span, found := findStorageTableSpan(lines, states)
	if !found {
		return appendStorageTable(lines, patch, eol), nil
	}

	type valueReplacement struct {
		text       string
		start, end int
	}
	replacements := make(map[int]valueReplacement, 2)
	var inserts []string

	requested := []struct {
		key   string
		value *string
	}{
		{key: "pool_dir", value: patch.PoolDir},
		{key: "cache_dir", value: patch.CacheDir},
		{key: "library_dir", value: patch.LibraryDir},
	}
	for _, req := range requested {
		if req.value == nil {
			continue
		}
		keyLine := -1
		for i := span.header + 1; i < span.end; i++ {
			if states[i] != tomlMultilineNone {
				continue
			}
			if _, ok := matchStorageKeyLine(lines[i].text, req.key); ok {
				keyLine = i
				break
			}
		}
		if keyLine < 0 {
			inserts = append(inserts, req.key+" = "+quoteTOMLString(*req.value))
			continue
		}
		eq, _ := matchStorageKeyLine(lines[keyLine].text, req.key)
		valueStart := eq + 1
		for valueStart < len(lines[keyLine].text) &&
			(lines[keyLine].text[valueStart] == ' ' || lines[keyLine].text[valueStart] == '\t') {
			valueStart++
		}
		endLine, endCol, err := scanTOMLValueEnd(lines, keyLine, valueStart)
		if err != nil {
			return nil, fmt.Errorf("storage.%s: %w", req.key, err)
		}
		replacements[keyLine] = valueReplacement{
			text:  lines[keyLine].text[:valueStart] + quoteTOMLString(*req.value) + lines[endLine].text[endCol:],
			start: keyLine,
			end:   endLine,
		}
	}

	out := make([]configLine, 0, len(lines)+len(inserts))
	inserted := len(inserts) == 0
	insertAt := len(lines)
	if !inserted {
		insertAt = storageInsertionPoint(lines, states, span)
		for _, r := range replacements {
			if insertAt > r.start && insertAt <= r.end {
				// The insertion point fell inside a multi-line value that is being
				// replaced; keep it after the replacement instead.
				insertAt = r.end + 1
			}
		}
	}
	emitInserts := func() {
		for _, text := range inserts {
			out = append(out, configLine{text: text, eol: eol})
		}
		inserted = true
	}

	for i := 0; i < len(lines); i++ {
		if i == insertAt && !inserted {
			emitInserts()
		}
		if r, ok := replacements[i]; ok {
			out = append(out, configLine{text: r.text, eol: lines[r.end].eol})
			i = r.end
			continue
		}
		out = append(out, lines[i])
	}
	if !inserted {
		out = appendLinesAtEnd(out, inserts, eol)
	}
	return out, nil
}

// appendStorageTable appends a new [storage] table holding only the requested
// keys to the end of the document.
func appendStorageTable(lines []configLine, patch StoragePathPatch, eol string) []configLine {
	texts := []string{"[storage]"}
	if patch.PoolDir != nil {
		texts = append(texts, "pool_dir = "+quoteTOMLString(*patch.PoolDir))
	}
	if patch.CacheDir != nil {
		texts = append(texts, "cache_dir = "+quoteTOMLString(*patch.CacheDir))
	}
	if patch.LibraryDir != nil {
		texts = append(texts, "library_dir = "+quoteTOMLString(*patch.LibraryDir))
	}
	return appendLinesAtEnd(lines, texts, eol)
}

// storageTableSpan records the physical line range of the top-level [storage]
// table: header is the header line index and end is the exclusive index of the
// next table header (or the document length).
type storageTableSpan struct {
	header int
	end    int
}

// findStorageTableSpan locates the top-level [storage] table. Only a header
// whose trimmed content is exactly "[storage]" (optionally followed by a
// comment) is accepted; array-of-tables and dotted headers start or terminate
// the span like any other header.
func findStorageTableSpan(lines []configLine, states []tomlMultilineState) (storageTableSpan, bool) {
	return findTableSpan(lines, states, "storage")
}

// findTableSpan locates a top-level [tableName] table. Only a header whose
// trimmed content is exactly "[<tableName>]" (optionally followed by a comment)
// is accepted; array-of-tables and dotted headers start or terminate the span
// like any other header.
func findTableSpan(lines []configLine, states []tomlMultilineState, tableName string) (storageTableSpan, bool) {
	span := storageTableSpan{header: -1, end: len(lines)}
	for i := range lines {
		if states[i] != tomlMultilineNone {
			continue
		}
		name, isArray, ok := parseTOMLTableHeader(lines[i].text)
		if !ok {
			continue
		}
		if span.header < 0 {
			if !isArray && name == tableName {
				span.header = i
				span.end = len(lines)
			}
			continue
		}
		span.end = i
		break
	}
	return span, span.header >= 0
}

// storageInsertionPoint returns the line index before which absent [storage]
// keys are inserted: directly after the last content line of the span, before
// trailing blank or comment lines and before the next table header.
func storageInsertionPoint(lines []configLine, states []tomlMultilineState, span storageTableSpan) int {
	for i := span.end - 1; i > span.header; i-- {
		if states[i] != tomlMultilineNone {
			continue
		}
		trimmed := strings.TrimSpace(lines[i].text)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		next := i + 1
		if next >= len(lines) || states[next] == tomlMultilineNone {
			return next
		}
	}
	return span.header + 1
}

// parseTOMLTableHeader parses a table header line such as "[storage]",
// "[[bandwidth.schedules]]", or "[storage] # comment". isArray reports whether
// the header opens an array of tables.
func parseTOMLTableHeader(text string) (name string, isArray bool, ok bool) {
	s := strings.TrimLeft(text, " \t")
	if !strings.HasPrefix(s, "[") {
		return "", false, false
	}
	open := 1
	closeToken := "]"
	if strings.HasPrefix(s, "[[") {
		open = 2
		closeToken = "]]"
		isArray = true
	}
	end := findHeaderClose(s, open, closeToken)
	if end < 0 {
		return "", false, false
	}
	rest := strings.TrimLeft(s[end+len(closeToken):], " \t")
	if rest != "" && rest[0] != '#' {
		return "", false, false
	}
	name = strings.TrimSpace(s[open:end])
	if name == "" {
		return "", false, false
	}
	return name, isArray, true
}

// findHeaderClose returns the index of closeToken in s starting at start,
// skipping over quoted key segments inside the header.
func findHeaderClose(s string, start int, closeToken string) int {
	for i := start; i < len(s); {
		switch s[i] {
		case '"':
			i = skipTOMLBasicString(s, i)
		case '\'':
			i = skipTOMLLiteralString(s, i)
		default:
			if strings.HasPrefix(s[i:], closeToken) {
				return i
			}
			i++
		}
	}
	return -1
}

// skipTOMLBasicString returns the index just past the basic string beginning at
// i, or len(text) when it is unterminated.
func skipTOMLBasicString(text string, i int) int {
	i++ // opening quote
	for i < len(text) {
		switch text[i] {
		case '\\':
			i += 2
		case '"':
			return i + 1
		default:
			i++
		}
	}
	return len(text)
}

// skipTOMLLiteralString returns the index just past the literal string
// beginning at i, or len(text) when it is unterminated.
func skipTOMLLiteralString(text string, i int) int {
	i++ // opening quote
	for i < len(text) && text[i] != '\'' {
		i++
	}
	if i < len(text) {
		return i + 1
	}
	return len(text)
}

// matchStorageKeyLine reports whether text is a top-level assignment of key and,
// if so, the byte offset of the '=' character.
func matchStorageKeyLine(text, key string) (int, bool) {
	s := strings.TrimLeft(text, " \t")
	if !strings.HasPrefix(s, key) {
		return 0, false
	}
	rest := s[len(key):]
	trimmed := strings.TrimLeft(rest, " \t")
	if !strings.HasPrefix(trimmed, "=") {
		return 0, false
	}
	return len(text) - len(s) + len(key) + (len(rest) - len(trimmed)), true
}

// tomlMultilineState tracks whether a physical line starts inside a TOML
// multiline string, so headers and keys embedded in string values are not
// mistaken for document structure.
type tomlMultilineState int

const (
	tomlMultilineNone tomlMultilineState = iota
	tomlMultilineBasic
	tomlMultilineLiteral
)

// scanMultilineState returns the multiline-string state at the end of text.
func scanMultilineState(text string, state tomlMultilineState) tomlMultilineState {
	i := 0
	for i < len(text) {
		switch state {
		case tomlMultilineNone:
			switch text[i] {
			case '#':
				return tomlMultilineNone
			case '"':
				if strings.HasPrefix(text[i:], `"""`) {
					state = tomlMultilineBasic
					i += 3
					continue
				}
				i = skipTOMLBasicString(text, i)
			case '\'':
				if strings.HasPrefix(text[i:], "'''") {
					state = tomlMultilineLiteral
					i += 3
					continue
				}
				i = skipTOMLLiteralString(text, i)
			default:
				i++
			}
		case tomlMultilineBasic:
			if text[i] == '\\' {
				i += 2
				continue
			}
			if strings.HasPrefix(text[i:], `"""`) {
				state = tomlMultilineNone
				i += 3
				continue
			}
			i++
		case tomlMultilineLiteral:
			if strings.HasPrefix(text[i:], "'''") {
				state = tomlMultilineNone
				i += 3
				continue
			}
			i++
		}
	}
	return state
}

// tomlValueScanState tracks whether the value scanner is inside a TOML string.
type tomlValueScanState int

const (
	valueScanNone tomlValueScanState = iota
	valueScanBasicString
	valueScanLiteralString
	valueScanMultilineBasic
	valueScanMultilineLiteral
)

// scanTOMLValueEnd locates the first physical position just past the TOML value
// that begins at line/col. It returns the line index and the byte offset within
// that line's text (excluding its terminator). Trailing whitespace and comments
// after the value are not part of it.
func scanTOMLValueEnd(lines []configLine, line, col int) (int, int, error) {
	state := valueScanNone
	depth := 0
	started := false
	for line < len(lines) {
		text := lines[line].text
		for col < len(text) {
			c := text[col]
			switch state {
			case valueScanNone:
				if !started {
					if c == ' ' || c == '\t' {
						col++
						continue
					}
					started = true
				}
				switch c {
				case '"':
					if strings.HasPrefix(text[col:], `"""`) {
						state = valueScanMultilineBasic
						col += 3
					} else {
						state = valueScanBasicString
						col++
					}
				case '\'':
					if strings.HasPrefix(text[col:], "'''") {
						state = valueScanMultilineLiteral
						col += 3
					} else {
						state = valueScanLiteralString
						col++
					}
				case '[', '{':
					depth++
					col++
				case ']', '}':
					depth--
					if depth < 0 {
						depth = 0
					}
					col++
				case '#':
					if depth == 0 {
						return line, col, nil
					}
					col = len(text)
				case ' ', '\t':
					if depth == 0 {
						return line, col, nil
					}
					col++
				default:
					col++
				}
			case valueScanBasicString:
				if c == '\\' {
					col += 2
					continue
				}
				if c == '"' {
					state = valueScanNone
				}
				col++
			case valueScanLiteralString:
				if c == '\'' {
					state = valueScanNone
				}
				col++
			case valueScanMultilineBasic:
				if c == '\\' {
					col += 2
					continue
				}
				if strings.HasPrefix(text[col:], `"""`) {
					state = valueScanNone
					col += 3
					continue
				}
				col++
			case valueScanMultilineLiteral:
				if strings.HasPrefix(text[col:], "'''") {
					state = valueScanNone
					col += 3
					continue
				}
				col++
			}
		}
		switch state {
		case valueScanBasicString, valueScanLiteralString:
			return 0, 0, errors.New("unterminated TOML string in existing value")
		case valueScanMultilineBasic, valueScanMultilineLiteral:
			line++
			col = 0
			continue
		}
		if depth > 0 {
			line++
			col = 0
			continue
		}
		return line, len(text), nil
	}
	if !started {
		return 0, 0, errors.New("missing TOML value")
	}
	return 0, 0, errors.New("unterminated TOML value")
}

// readConfigFileForPatch returns the current bytes and permission bits of path.
// A missing file is reported with exists=false and no error.
func readConfigFileForPatch(path string) ([]byte, os.FileMode, bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, false, nil
		}
		return nil, 0, false, fmt.Errorf("stat config %q: %w", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, false, nil
		}
		return nil, 0, false, fmt.Errorf("read config %q: %w", path, err)
	}
	return data, info.Mode().Perm(), true, nil
}

// writeConfigFileAtomic saves a pre-image backup next to path, then writes data
// to a same-mode temporary file in the same directory, fsyncs it, and renames it
// over path. Any error leaves path untouched.
func writeConfigFileAtomic(path string, data, preImage []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	backupPath := path + ".bak"
	if err := os.WriteFile(backupPath, preImage, mode); err != nil {
		return fmt.Errorf("write config backup %q: %w", backupPath, err)
	}

	tmp, err := os.CreateTemp(dir, ".config-*.toml.tmp")
	if err != nil {
		return fmt.Errorf("create temp config file in %q: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp config file: %w", err)
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp config file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp config file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp config file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp config to %q: %w", path, err)
	}
	cleanup = false
	return nil
}
