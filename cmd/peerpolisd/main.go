package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	"golang.org/x/sync/errgroup"
)

const defaultDevPassphrase = "peerpolis-local-dev-passphrase"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "peerpolisd: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("peerpolisd", flag.ContinueOnError)
	var (
		dataDir     string
		grpcAddr    string
		p2pAddrsCSV string
		deviceName  string
		passphrase  string
		disableMDNS bool
		disableDHT  bool
		disableNAT  bool
	)
	fs.StringVar(&dataDir, "data-dir", "", "Override XDG data directory")
	fs.StringVar(&grpcAddr, "grpc-addr", "", "Override local gRPC listen address (e.g. 127.0.0.1:17421 or unix:///path/to/sock)")
	fs.StringVar(&p2pAddrsCSV, "p2p-addrs", "", "Comma-separated libp2p multiaddrs to listen on")
	fs.StringVar(&deviceName, "device-name", "", "Device name for generated DeviceCertificate (defaults to hostname)")
	fs.StringVar(&passphrase, "passphrase", "", "Passphrase for user.key.enc (or set PEERPOLIS_PASSPHRASE)")
	fs.BoolVar(&disableMDNS, "disable-mdns", false, "Disable LAN mDNS discovery")
	fs.BoolVar(&disableDHT, "disable-dht", false, "Disable Kademlia DHT discovery")
	fs.BoolVar(&disableNAT, "disable-nat", false, "Disable AutoNAT/Relay/HolePunching")

	if err := fs.Parse(args); err != nil {
		return err
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		return fmt.Errorf("resolve paths: %w", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		return fmt.Errorf("ensure directories: %w", err)
	}

	cfg, err := config.Load(paths.ConfigPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if grpcAddr != "" {
		cfg.Listen.GRPCAddr = grpcAddr
	}
	if p2pAddrsCSV != "" {
		var parsed []string
		for _, a := range strings.Split(p2pAddrsCSV, ",") {
			trimmed := strings.TrimSpace(a)
			if trimmed != "" {
				parsed = append(parsed, trimmed)
			}
		}
		if len(parsed) > 0 {
			cfg.Listen.P2PAddrs = parsed
		}
	}

	if passphrase == "" {
		passphrase = os.Getenv("PEERPOLIS_PASSPHRASE")
	}
	if passphrase == "" {
		passphrase = defaultDevPassphrase
	}

	if deviceName == "" {
		hostName, herr := os.Hostname()
		if herr != nil || hostName == "" {
			deviceName = "peerpolis-node"
		} else {
			deviceName = hostName
		}
	}

	id, err := loadOrCreateIdentity(paths, deviceName, []byte(passphrase), logger)
	if err != nil {
		return err
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	db, err := storage.Open(sigCtx, paths.DBPath)
	if err != nil {
		return fmt.Errorf("open sqlite db: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if cerr := db.Close(shutdownCtx); cerr != nil {
			logger.Error("failed closing sqlite db", "err", cerr)
		}
	}()

	repo := storage.NewRepository(db)

	host, err := control.NewHost(sigCtx, id, control.HostConfig{
		ListenAddrs: cfg.Listen.P2PAddrs,
		EnableMDNS:  !disableMDNS,
		EnableDHT:   !disableDHT,
		EnableNAT:   !disableNAT,
		Logger:      logger,
	})
	if err != nil {
		return fmt.Errorf("start libp2p host: %w", err)
	}
	defer func() {
		if cerr := host.Close(); cerr != nil {
			logger.Error("failed closing libp2p host", "err", cerr)
		}
	}()

	groupMgr, err := control.NewGroupManager(sigCtx, host, repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: true,
		Logger:              logger,
	})
	if err != nil {
		return fmt.Errorf("start group manager: %w", err)
	}
	defer func() {
		if cerr := groupMgr.Close(); cerr != nil {
			logger.Error("failed closing group manager", "err", cerr)
		}
	}()

	grpcSrv, err := api.NewGRPCServer(cfg.Listen.GRPCAddr, host, groupMgr)
	if err != nil {
		return fmt.Errorf("start grpc server: %w", err)
	}
	defer grpcSrv.Stop()

	logger.Info("peerpolisd started",
		"user_id", id.UserID(),
		"peer_id", host.PeerID().String(),
		"grpc_addr", grpcSrv.Addr(),
		"p2p_addrs", host.FullAddrs(),
		"data_dir", paths.DataDir,
	)

	eg, gctx := errgroup.WithContext(sigCtx)
	eg.Go(func() error {
		return groupMgr.Run(gctx)
	})
	eg.Go(func() error {
		return grpcSrv.Serve(gctx)
	})

	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("daemon subsystem error: %w", err)
	}

	logger.Info("peerpolisd shutting down cleanly")
	return nil
}

func loadOrCreateIdentity(paths config.Paths, deviceName string, passphrase []byte, logger *slog.Logger) (*ppcrypto.Identity, error) {
	now := time.Now().UTC()
	if _, err := os.Stat(paths.UserKeyPath); err == nil {
		id, lerr := ppcrypto.LoadIdentityFiles(paths.UserKeyPath, paths.NodeKeyPath, paths.DeviceCertPath, passphrase, now)
		if lerr != nil {
			return nil, fmt.Errorf("load persisted identity: %w", lerr)
		}
		logger.Info("loaded persisted identity", "user_id", id.UserID(), "device_name", id.DeviceCertificate().GetDeviceName())
		return id, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat user key %q: %w", paths.UserKeyPath, err)
	}

	id, err := ppcrypto.GenerateIdentity(deviceName, now, 0)
	if err != nil {
		return nil, fmt.Errorf("generate identity: %w", err)
	}
	if err := ppcrypto.SaveIdentityFiles(paths.UserKeyPath, paths.NodeKeyPath, paths.DeviceCertPath, id, passphrase); err != nil {
		return nil, fmt.Errorf("save identity files: %w", err)
	}
	logger.Info("generated new identity", "user_id", id.UserID(), "device_name", deviceName)
	return id, nil
}
