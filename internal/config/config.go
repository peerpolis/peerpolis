package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/BurntSushi/toml"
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
)

// Paths holds all XDG-compliant filesystem locations defined in SPEC.md Section 5.1.
type Paths struct {
	DataDir        string
	IdentityDir    string
	UserKeyPath    string
	DeviceKeyPath  string
	NodeKeyPath    string
	DeviceCertPath string
	DBDir          string
	DBPath         string
	StorageDir     string
	ManifestsDir   string
	GroupPoolDir   string
	StreamCacheDir string
	ConfigPath     string
	GRPCSocketPath string
}

// ResolvePaths computes the PeerPolis directory layout.
// When baseDir is non-empty it is used directly; otherwise $XDG_DATA_HOME/peerpolis
// (or ~/.local/share/peerpolis) is used.
func ResolvePaths(baseDir string) (Paths, error) {
	dataDir := baseDir
	if dataDir == "" {
		if xdg := os.Getenv("XDG_DATA_HOME"); xdg != "" {
			dataDir = filepath.Join(xdg, "peerpolis")
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return Paths{}, fmt.Errorf("resolve user home dir: %w", err)
			}
			dataDir = filepath.Join(home, ".local", "share", "peerpolis")
		}
	}

	absDataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return Paths{}, fmt.Errorf("resolve absolute data dir %q: %w", dataDir, err)
	}

	identityDir := filepath.Join(absDataDir, "identity")
	dbDir := filepath.Join(absDataDir, "db")
	storageDir := filepath.Join(absDataDir, "storage")

	socketPath := filepath.Join(absDataDir, "peerpolis.sock")
	if baseDir == "" {
		if runtimeDir := os.Getenv("XDG_RUNTIME_DIR"); runtimeDir != "" {
			socketPath = filepath.Join(runtimeDir, "peerpolis.sock")
		}
	}

	return Paths{
		DataDir:        absDataDir,
		IdentityDir:    identityDir,
		UserKeyPath:    filepath.Join(identityDir, "user.key.enc"),
		DeviceKeyPath:  filepath.Join(identityDir, "device.key.enc"),
		NodeKeyPath:    filepath.Join(identityDir, "node.key"),
		DeviceCertPath: filepath.Join(identityDir, "device.cert.pb"),
		DBDir:          dbDir,
		DBPath:         filepath.Join(dbDir, "peerpolis.db"),
		StorageDir:     storageDir,
		ManifestsDir:   filepath.Join(storageDir, "manifests"),
		GroupPoolDir:   filepath.Join(storageDir, "group_pool"),
		StreamCacheDir: filepath.Join(storageDir, "stream_cache"),
		ConfigPath:     filepath.Join(absDataDir, "config.toml"),
		GRPCSocketPath: socketPath,
	}, nil
}

// DefaultGRPCSocketAddr returns the unix:// URI for p.GRPCSocketPath.
func (p Paths) DefaultGRPCSocketAddr() string {
	return "unix://" + p.GRPCSocketPath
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
	}

	for _, d := range dirs {
		if err := os.MkdirAll(d.path, d.perm); err != nil {
			return fmt.Errorf("create directory %q: %w", d.path, err)
		}
	}
	return nil
}

// Config represents the daemon TOML configuration file (config.toml).
type Config struct {
	Listen    ListenConfig    `toml:"listen"`
	Storage   StorageConfig   `toml:"storage"`
	Bandwidth BandwidthConfig `toml:"bandwidth"`
	DataPlane DataPlaneConfig `toml:"data_plane"`
	Search    SearchConfig    `toml:"search"`
	Network   NetworkConfig   `toml:"network"`
	Seedbox   SeedboxConfig   `toml:"seedbox"`
	Stremio   StremioConfig   `toml:"stremio"`
}

// StremioConfig configures the opt-in loopback-only Stremio Addon Protocol v3 HTTP bridge.
type StremioConfig struct {
	Enabled bool   `toml:"enabled"`
	Token   string `toml:"token"`
}

// NetworkConfig configures NAT traversal relays, DHT bootstrap peers, and optional loopback metrics.
type NetworkConfig struct {
	RelayAddrs     []string `toml:"relay_addrs"`
	BootstrapPeers []string `toml:"bootstrap_peers"`
	MetricsAddr    string   `toml:"metrics_addr"`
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
	}
}

// Load reads a TOML config file overlaid onto DefaultConfig.
// If the file does not exist, DefaultConfig is returned without error.
func Load(path string) (Config, error) {
	cfg := DefaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return cfg, nil
		}
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}

	if _, err := toml.Decode(string(data), &cfg); err != nil {
		return Config{}, fmt.Errorf("decode config %q: %w", path, err)
	}
	if cfg.Storage.PerGroupPoolCaps == nil {
		cfg.Storage.PerGroupPoolCaps = map[string]uint64{}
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
