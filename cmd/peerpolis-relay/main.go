package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/peerpolis/peerpolis/internal/diag"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/version"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "peerpolis-relay: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("peerpolis-relay", flag.ContinueOnError)
	var (
		dataDir                string
		listenAddrsCSV         string
		bootstrapPeersCSV      string
		metricsAddr            string
		maxReservations        int
		maxCircuits            int
		maxReservationsPerPeer int
		maxReservationsPerIP   int
		reservationTTL         time.Duration
		circuitDuration        time.Duration
		circuitDataBytes       int64
		disableDHT             bool
		allowPrivateAddrs      bool
		showVersion            bool
	)
	fs.StringVar(&dataDir, "data-dir", "", "Directory for persistent relay identity key (relay.key)")
	fs.StringVar(&listenAddrsCSV, "listen-addrs", "/ip4/0.0.0.0/udp/4001/quic-v1,/ip4/0.0.0.0/tcp/4001", "Comma-separated libp2p listen multiaddrs")
	fs.StringVar(&bootstrapPeersCSV, "bootstrap-peers", "", "Comma-separated Kademlia DHT bootstrap /p2p/<PeerID> multiaddrs")
	fs.StringVar(&metricsAddr, "metrics-addr", "", "Optional loopback-only Prometheus /metrics listen address (e.g. 127.0.0.1:17423)")
	fs.IntVar(&maxReservations, "max-reservations", ppnet.DefaultRelayMaxReservations, "Maximum concurrent Circuit Relay v2 reservations")
	fs.IntVar(&maxCircuits, "max-circuits", ppnet.DefaultRelayMaxCircuits, "Maximum concurrent relayed circuits per peer")
	fs.IntVar(&maxReservationsPerPeer, "max-reservations-per-peer", ppnet.DefaultRelayMaxReservationsPerPeer, "Maximum reservations per peer")
	fs.IntVar(&maxReservationsPerIP, "max-reservations-per-ip", ppnet.DefaultRelayMaxReservationsPerIP, "Maximum reservations per IP")
	fs.DurationVar(&reservationTTL, "reservation-ttl", ppnet.DefaultRelayReservationTTL, "Circuit Relay v2 reservation TTL")
	fs.DurationVar(&circuitDuration, "circuit-duration", ppnet.DefaultRelayCircuitDuration, "Maximum duration per relayed circuit")
	fs.Int64Var(&circuitDataBytes, "circuit-data-bytes", ppnet.DefaultRelayCircuitDataBytes, "Maximum bytes relayed per direction per circuit")
	fs.BoolVar(&disableDHT, "disable-dht", false, "Disable Kademlia DHT bootstrapper server")
	fs.BoolVar(&allowPrivateAddrs, "allow-private-addrs", false, "Allow non-public/LAN addresses in Circuit Relay v2 reservations (for private networks/testing)")
	fs.BoolVar(&showVersion, "version", false, "Print build version and exit")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if showVersion {
		_, err := fmt.Fprintf(os.Stdout, "peerpolis-relay %s\n", version.String())
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	var keyPath string
	if trimmed := strings.TrimSpace(dataDir); trimmed != "" {
		absDir, err := filepath.Abs(trimmed)
		if err != nil {
			return fmt.Errorf("resolve data-dir %q: %w", trimmed, err)
		}
		keyPath = filepath.Join(absDir, "relay.key")
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	srv, err := ppnet.NewRelayServer(sigCtx, ppnet.RelayServerConfig{
		ListenAddrs:            splitCSV(listenAddrsCSV),
		IdentityKeyPath:        keyPath,
		BootstrapPeers:         splitCSV(bootstrapPeersCSV),
		MaxReservations:        maxReservations,
		MaxCircuits:            maxCircuits,
		MaxReservationsPerPeer: maxReservationsPerPeer,
		MaxReservationsPerIP:   maxReservationsPerIP,
		ReservationTTL:         reservationTTL,
		CircuitDuration:        circuitDuration,
		CircuitDataBytes:       circuitDataBytes,
		DisableDHT:             disableDHT,
		AllowPrivateAddrs:      allowPrivateAddrs,
		Logger:                 logger,
	})
	if err != nil {
		return err
	}
	defer func() {
		if cerr := srv.Close(); cerr != nil {
			logger.Warn("relay server close error", "err", cerr)
		}
	}()

	var metricsSrv *diag.MetricsServer
	if trimmedMetrics := strings.TrimSpace(metricsAddr); trimmedMetrics != "" {
		metricsSrv, err = diag.NewMetricsServer(diag.MetricsConfig{
			ListenAddr: trimmedMetrics,
			Renderer: func(_ context.Context) (string, error) {
				return diag.RenderRelayMetrics(srv.Stats()), nil
			},
			Logger: logger,
		})
		if err != nil {
			return fmt.Errorf("start relay metrics server: %w", err)
		}
		logger.Info("relay loopback metrics server listening", "url", metricsSrv.URL())
	}

	eg, gctx := errgroup.WithContext(sigCtx)
	if metricsSrv != nil {
		eg.Go(func() error {
			return metricsSrv.Serve(gctx)
		})
	}
	eg.Go(func() error {
		<-gctx.Done()
		return nil
	})

	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Info("peerpolis relay server stopped")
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
