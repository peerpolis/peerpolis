package node

import (
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/connmgr"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

const defaultDevPassphrase = "peerpolis-local-dev-passphrase"

// Config configures an embeddable pure-Go PeerPolis daemon Node (CGO_ENABLED=0).
// Unset fields fall back to config.toml and XDG-compliant defaults.
type Config struct {
	// DataDir overrides the XDG data directory (defaults to $XDG_DATA_HOME/peerpolis or ~/.local/share/peerpolis).
	DataDir string

	// GRPCAddr overrides the local gRPC Control API listen address (e.g. "unix:///path/to/sock" or "127.0.0.1:0").
	GRPCAddr string

	// HTTPStreamAddr overrides the local HTTP Range media streaming proxy address (loopback only, e.g. "127.0.0.1:0").
	HTTPStreamAddr string

	// P2PAddrs overrides libp2p multiaddrs (e.g. "/ip4/127.0.0.1/tcp/0").
	P2PAddrs []string

	// PrivateDirectAddr overrides the direct SwarmAuthToken TCP listener address (default "0.0.0.0:0").
	PrivateDirectAddr string

	// PublicListenAddr overrides the publicClient BitTorrent listen address (default ":0").
	PublicListenAddr string

	// DeviceName sets the name embedded in newly generated DeviceCertificates (defaults to os.Hostname).
	DeviceName string

	// Passphrase unlocks/encrypts user.key.enc (falls back to PEERPOLIS_PASSPHRASE, then local dev default).
	Passphrase string

	// Control Plane discovery toggles.
	DisableMDNS bool
	DisableDHT  bool
	DisableNAT  bool

	// DisablePublicBTNetwork disables external Mainline DHT, public trackers, and public PEX on publicClient
	// (useful for hermetic tests and offline deployments; NoUpload remains permanently false).
	DisablePublicBTNetwork bool

	// AllowLoopbackDebridHTTP permits plain http:// Debrid sources only for loopback addresses
	// (hermetic httptest verification). Production Debrid sources must use https.
	AllowLoopbackDebridHTTP bool

	// TransferTelemetryInterval overrides the live transfer sampling cadence (default 500ms).
	TransferTelemetryInterval time.Duration

	// Milestone 12: optional storage root overrides (empty = config.toml / XDG defaults).
	PoolDir  string
	CacheDir string

	// AcceptStorageRelocation permits startup after the configured pool/cache roots changed.
	AcceptStorageRelocation bool

	// IgnoreStorageOverrides ignores config.toml pool_dir/cache_dir (diagnostics escape hatch).
	IgnoreStorageOverrides bool

	// GlobalShareReconcileInterval overrides the global-share retry cadence (default 60s).
	GlobalShareReconcileInterval time.Duration

	// Federated Ultrapeer Search settings (Milestone 6A).
	IsUltrapeer             bool
	UltrapeerBootstrapAddrs []string
	LargeGroupPeerThreshold int
	QueryTTL                uint32

	// Core M33 egress-control overrides (empty = config.toml value).
	ProxyURL          string
	ProxyKillSwitch   bool
	ProxyAllowInbound bool
	IPFilterMode      string
	IPFilterCIDRs     []string
	IPFilterFile      string

	// Milestone 16: optional UPnP-IGD / NAT-PMP port mapping. PortMapping
	// overrides config.toml network.port_mapping (auto|upnp|natpmp|off; empty =
	// config file/default). PortMappingLeaseSeconds overrides the requested
	// lease (0 = config file/default). Both are forced off by DisableNAT and by
	// ForceReachabilityPrivate. Embedders can pass "off" as an escape hatch.
	PortMapping             string
	PortMappingLeaseSeconds int

	// Production NAT Traversal, Headless Seedbox, Storage Hygiene & Diagnostics (Milestone 8).
	HeadlessSeedbox   bool
	RelayAddrs        []string
	BootstrapPeers    []string
	MetricsAddr       string // Optional loopback-only Prometheus /metrics endpoint (empty = disabled)
	ForceReachability ppnet.ReachabilityMode
	ConnectionGater   connmgr.ConnectionGater
	GCInterval        time.Duration
	AuditInterval     time.Duration
	GCGracePeriod     time.Duration
	DisableGCGrace    bool

	// Core M34: opt-in, local-network-only, read-only media server
	// (DLNA/UPnP AV + Subsonic-compatible subset). Empty/zero values fall back to
	// config.toml [mediaserver]; DisableMediaServer is a hard off switch for tests.
	EnableMediaServer   bool
	DisableMediaServer  bool
	MediaServerBind     string
	MediaServerAllowLAN bool
	MediaServerDLNA     bool

	// Core M35: opt-in, token-authenticated HTTP remote-control console.
	// Empty/zero values fall back to config.toml [remote]; DisableRemoteControl is
	// a hard off switch for embedders and tests.
	EnableRemoteControl   bool
	DisableRemoteControl  bool
	RemoteControlBind     string
	RemoteControlAllowLAN bool
	RemoteControlTLSCert  string
	RemoteControlTLSKey   string

	// Ephemeral Group Sessions & Opt-In Loopback Stremio Addon Bridge (Milestone 9).
	EnableStremioBridge      bool
	StremioToken             string
	SessionHeartbeatInterval time.Duration
	SessionParticipantTTL    time.Duration

	// Logger overrides the structured slog.Logger (defaults to text logger on os.Stdout).
	Logger *slog.Logger
}

func resolveDeviceName(configured string) string {
	if trimmed := strings.TrimSpace(configured); trimmed != "" {
		return trimmed
	}
	hostName, err := os.Hostname()
	if err != nil || strings.TrimSpace(hostName) == "" {
		return "peerpolis-node"
	}
	return hostName
}

func resolvePassphrase(configured string) string {
	if configured != "" {
		return configured
	}
	if env := os.Getenv("PEERPOLIS_PASSPHRASE"); env != "" {
		return env
	}
	return defaultDevPassphrase
}
