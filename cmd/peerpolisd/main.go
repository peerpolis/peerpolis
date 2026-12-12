package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/peerpolis/peerpolis/internal/version"
	"github.com/peerpolis/peerpolis/pkg/node"
)

// cidrList is a repeatable --ip-filter-cidr flag.
type cidrList []string

func (c *cidrList) String() string { return strings.Join(*c, ",") }

func (c *cidrList) Set(value string) error {
	*c = append(*c, strings.TrimSpace(value))
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "peerpolisd: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("peerpolisd", flag.ContinueOnError)
	var (
		dataDir             string
		grpcAddr            string
		httpStreamAddr      string
		p2pAddrsCSV         string
		deviceName          string
		passphrase          string
		disableMDNS         bool
		disableDHT          bool
		disableNAT          bool
		isUltrapeer         bool
		ultrapeerPeersCSV   string
		headless            bool
		seedbox             bool
		relayAddrsCSV       string
		bootstrapPeersCSV   string
		metricsAddr         string
		portMapping         string
		portMappingLease    int
		enableStremioBridge bool
		stremioToken        string
		enableMediaServer   bool
		mediaServerAddr     string
		mediaServerAllowLAN bool
		mediaServerDLNA     bool
		enableRemote        bool
		remoteAddr          string
		remoteAllowLAN      bool
		remoteTLSCert       string
		remoteTLSKey        string
		proxyURL            string
		proxyKillSwitch     bool
		proxyAllowInbound   bool
		ipFilterMode        string
		ipFilterFile        string
		ipFilterCIDRs       cidrList
		showVersion         bool
	)
	fs.StringVar(&dataDir, "data-dir", "", "Override XDG data directory")
	fs.StringVar(&grpcAddr, "grpc-addr", "", "Override local gRPC listen address (e.g. unix:///path/to/sock or 127.0.0.1:17421)")
	fs.StringVar(&httpStreamAddr, "http-stream-addr", "", "Override local HTTP Range streaming proxy address (loopback only, default 127.0.0.1:17420)")
	fs.StringVar(&p2pAddrsCSV, "p2p-addrs", "", "Comma-separated libp2p multiaddrs to listen on")
	fs.StringVar(&deviceName, "device-name", "", "Device name for generated DeviceCertificate (defaults to hostname)")
	fs.StringVar(&passphrase, "passphrase", "", "Passphrase for user.key.enc (or set PEERPOLIS_PASSPHRASE)")
	fs.BoolVar(&disableMDNS, "disable-mdns", false, "Disable LAN mDNS discovery")
	fs.BoolVar(&disableDHT, "disable-dht", false, "Disable Kademlia DHT discovery")
	fs.BoolVar(&disableNAT, "disable-nat", false, "Disable NAT traversal (AutoNAT/Relay/HolePunching) and UPnP/NAT-PMP port mapping")
	fs.BoolVar(&isUltrapeer, "ultrapeer", false, "Act as a federated search Ultrapeer for Public and large groups")
	fs.StringVar(&ultrapeerPeersCSV, "ultrapeer-peers", "", "Comma-separated Ultrapeer /p2p/<PeerID> multiaddrs")
	fs.BoolVar(&headless, "headless", false, "Run in headless seedbox profile (24/7 server/NAS/VPS mode)")
	fs.BoolVar(&seedbox, "seedbox", false, "Alias for --headless (24/7 headless seedbox profile)")
	fs.StringVar(&relayAddrsCSV, "relay-addrs", "", "Comma-separated static Circuit Relay v2 /p2p/<PeerID> multiaddrs")
	fs.StringVar(&bootstrapPeersCSV, "bootstrap-peers", "", "Comma-separated Kademlia DHT bootstrap /p2p/<PeerID> multiaddrs")
	fs.StringVar(&metricsAddr, "metrics-addr", "", "Optional loopback-only Prometheus /metrics listen address (e.g. 127.0.0.1:17422)")
	fs.StringVar(&portMapping, "port-mapping", "", "Port mapping strategy: auto, upnp, natpmp, or off (default: config.toml/auto)")
	fs.IntVar(&portMappingLease, "port-mapping-lease-seconds", 0, "Requested UPnP/NAT-PMP mapping lease in seconds (default: config.toml/3600, valid 60-86400)")
	fs.StringVar(&proxyURL, "proxy-url", "", "Egress proxy URL: socks5://, socks5h:// or http:// (no inline credentials)")
	fs.BoolVar(&proxyKillSwitch, "proxy-kill-switch", false, "Fail closed when the proxy is unavailable (no direct fallback)")
	fs.BoolVar(&proxyAllowInbound, "proxy-allow-inbound", false, "Keep port mapping enabled while proxied (inbound stays direct)")
	fs.StringVar(&ipFilterMode, "ip-filter-mode", "", "Peer IP filter mode: off, deny, or allow")
	fs.StringVar(&ipFilterFile, "ip-filter-file", "", "Peer IP filter CIDR file path")
	fs.Var(&ipFilterCIDRs, "ip-filter-cidr", "Peer IP filter CIDR (repeatable)")
	fs.BoolVar(&enableStremioBridge, "enable-stremio-bridge", false, "Enable opt-in loopback-only Stremio Addon Protocol v3 HTTP bridge")
	fs.StringVar(&stremioToken, "stremio-token", "", "Optional high-entropy token for Stremio bridge (auto-generated if empty)")
	fs.BoolVar(&enableMediaServer, "enable-media-server", false, "Force-enable the read-only media server (on by default since 0.58.0; disable with [mediaserver] enabled = false)")
	fs.StringVar(&mediaServerAddr, "media-server-addr", "", "Media server listen address (loopback only unless --media-server-allow-lan)")
	fs.BoolVar(&mediaServerAllowLAN, "media-server-allow-lan", false, "Allow the media server to bind/advertise on the local network")
	fs.BoolVar(&mediaServerDLNA, "media-server-dlna", false, "Enable DLNA/UPnP AV discovery (requires --media-server-allow-lan)")
	fs.BoolVar(&enableRemote, "enable-remote", false, "Enable the opt-in token-authenticated HTTP remote-control console and web UI")
	fs.StringVar(&remoteAddr, "remote-addr", "", "Remote-control console listen address (loopback only unless --remote-allow-lan)")
	fs.BoolVar(&remoteAllowLAN, "remote-allow-lan", false, "Allow the remote-control console to bind on the local network")
	fs.StringVar(&remoteTLSCert, "remote-tls-cert", "", "Optional PEM certificate for the remote-control console (requires --remote-tls-key)")
	fs.StringVar(&remoteTLSKey, "remote-tls-key", "", "Optional PEM private key for the remote-control console (requires --remote-tls-cert)")
	fs.BoolVar(&showVersion, "version", false, "Print build version and exit")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if showVersion {
		_, err := fmt.Fprintf(os.Stdout, "peerpolisd %s\n", version.String())
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	n, err := node.New(sigCtx, node.Config{
		DataDir:                 dataDir,
		GRPCAddr:                grpcAddr,
		HTTPStreamAddr:          httpStreamAddr,
		P2PAddrs:                splitCSV(p2pAddrsCSV),
		DeviceName:              deviceName,
		Passphrase:              passphrase,
		DisableMDNS:             disableMDNS,
		DisableDHT:              disableDHT,
		DisableNAT:              disableNAT,
		IsUltrapeer:             isUltrapeer,
		UltrapeerBootstrapAddrs: splitCSV(ultrapeerPeersCSV),
		HeadlessSeedbox:         headless || seedbox,
		RelayAddrs:              splitCSV(relayAddrsCSV),
		BootstrapPeers:          splitCSV(bootstrapPeersCSV),
		MetricsAddr:             metricsAddr,
		PortMapping:             portMapping,
		PortMappingLeaseSeconds: portMappingLease,
		ProxyURL:                proxyURL,
		ProxyKillSwitch:         proxyKillSwitch,
		ProxyAllowInbound:       proxyAllowInbound,
		IPFilterMode:            ipFilterMode,
		IPFilterCIDRs:           ipFilterCIDRs,
		IPFilterFile:            ipFilterFile,
		EnableStremioBridge:     enableStremioBridge,
		StremioToken:            stremioToken,
		EnableMediaServer:       enableMediaServer,
		MediaServerBind:         mediaServerAddr,
		MediaServerAllowLAN:     mediaServerAllowLAN,
		MediaServerDLNA:         mediaServerDLNA,
		EnableRemoteControl:     enableRemote,
		RemoteControlBind:       remoteAddr,
		RemoteControlAllowLAN:   remoteAllowLAN,
		RemoteControlTLSCert:    remoteTLSCert,
		RemoteControlTLSKey:     remoteTLSKey,
		Logger:                  logger,
	})
	if err != nil {
		return err
	}

	if err := n.Start(sigCtx); err != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
		return fmt.Errorf("start node: %w", err)
	}

	waitErr := n.Wait()

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stopErr := n.Stop(shutCtx)

	if waitErr != nil {
		return fmt.Errorf("daemon subsystem error: %w", waitErr)
	}
	if stopErr != nil {
		return fmt.Errorf("daemon shutdown error: %w", stopErr)
	}
	return nil
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
