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
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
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
		dataDir        string
		grpcAddr       string
		httpStreamAddr string
		p2pAddrsCSV    string
		deviceName     string
		passphrase     string
		disableMDNS    bool
		disableDHT     bool
		disableNAT     bool
	)
	fs.StringVar(&dataDir, "data-dir", "", "Override XDG data directory")
	fs.StringVar(&grpcAddr, "grpc-addr", "", "Override local gRPC listen address (e.g. unix:///path/to/sock or 127.0.0.1:17421)")
	fs.StringVar(&httpStreamAddr, "http-stream-addr", "", "Override local HTTP Range streaming proxy address (loopback only, default 127.0.0.1:17420)")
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
	} else if _, statErr := os.Stat(paths.ConfigPath); errors.Is(statErr, os.ErrNotExist) {
		// Default to Unix Domain Socket ($XDG_RUNTIME_DIR/peerpolis.sock or <DataDir>/peerpolis.sock)
		// when no explicit TCP address is configured.
		cfg.Listen.GRPCAddr = paths.DefaultGRPCSocketAddr()
	}
	if httpStreamAddr != "" {
		cfg.Listen.HTTPStreamAddr = httpStreamAddr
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

	authTransport, err := data.NewAuthTransport(host.Raw(), data.AuthTransportConfig{
		DirectListenAddr: cfg.DataPlane.PrivateDirectAddr,
		Logger:           logger,
	})
	if err != nil {
		return fmt.Errorf("start auth transport: %w", err)
	}

	dedupStore, err := data.NewDedupStore(paths.GroupPoolDir)
	if err != nil {
		_ = authTransport.Close()
		return fmt.Errorf("init dedup store: %w", err)
	}
	defer func() {
		if cerr := dedupStore.Close(); cerr != nil {
			logger.Error("failed closing dedup store", "err", cerr)
		}
	}()

	swarmEngine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         paths.ManifestsDir,
		StreamCacheDir:       paths.StreamCacheDir,
		DedupStore:           dedupStore,
		Auth:                 authTransport,
		Groups:               &groupContextAdapter{gm: groupMgr},
		StreamCatalog:        api.NewStreamCatalogAdapter(repo, groupMgr),
		PublishPEX:           groupMgr.PublishPrivatePEX,
		Logger:               logger,
		PublicListenAddr:     cfg.DataPlane.PublicListenAddr,
		EnablePublicDHT:      cfg.DataPlane.EnablePublicDHT && !disableDHT,
		EnablePublicTrackers: cfg.DataPlane.EnablePublicTrackers,
		EnablePublicPEX:      cfg.DataPlane.EnablePublicPEX,
	})
	if err != nil {
		_ = authTransport.Close()
		return fmt.Errorf("start swarm engine: %w", err)
	}
	defer func() {
		if cerr := swarmEngine.Close(); cerr != nil {
			logger.Error("failed closing swarm engine", "err", cerr)
		}
	}()

	groupMgr.SetPrivatePEXHandler(func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		if err := swarmEngine.AddGroupPeer(ctx, ann.GroupId, ann.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		}); err != nil {
			logger.Debug("add group peer from private pex failed", "group_id", ann.GroupId, "err", err)
		}
	})

	searchIdx, err := search.NewLocalFTSIndex(repo)
	if err != nil {
		return fmt.Errorf("init search index: %w", err)
	}
	groupMgr.SetCatalogIndexer(searchIdx)

	channelMgr, err := control.NewChannelManager(groupMgr, repo, control.ChannelManagerConfig{
		GroupPoolDir:          paths.GroupPoolDir,
		Swarm:                 &channelSwarmAdapter{engine: swarmEngine},
		Logger:                logger,
		DisableDirectAutoSeed: true,
	})
	if err != nil {
		return fmt.Errorf("init channel service: %w", err)
	}

	contractEngine, err := contract.NewEngine(
		host.Raw(),
		id,
		repo,
		&contractControlAdapter{gm: groupMgr},
		&contractSwarmAdapter{engine: swarmEngine},
		contract.EngineConfig{
			GroupPoolDir: paths.GroupPoolDir,
			Logger:       logger,
		},
	)
	if err != nil {
		return fmt.Errorf("init contract engine: %w", err)
	}
	defer contractEngine.Close()

	groupMgr.SetEventHook(contractEngine.HandleGroupEvent)
	authTransport.SetPeerAdmissionFunc(contractEngine.ValidatePeerDownloadAllowed)

	mountWatcher, err := indexer.NewWatcher(func(ctx context.Context, target indexer.WatchTarget) {
		mounts, merr := repo.ListShareMounts(ctx, target.GroupID)
		if merr != nil {
			logger.Warn("reindex watcher: list share mounts failed", "group_id", target.GroupID, "err", merr)
			return
		}
		for _, m := range mounts {
			if m.LocalPath != target.LocalPath {
				continue
			}
			excludes, _ := repo.ListChildMountsOtherGroups(ctx, m.LocalPath, m.GroupID)
			manifest, ierr := swarmEngine.IndexAndSeed(ctx, data.IndexRequest{
				GroupID:              m.GroupID,
				LocalPath:            m.LocalPath,
				SwarmVisibility:      m.SwarmVisibility,
				GenerateHybrid:       len(m.InfoHashV1) == 20,
				RequestProactiveSeed: m.RequestProactiveSeed,
				ExcludeSubpaths:      excludes,
			})
			if ierr != nil {
				logger.Warn("reindex watcher: index failed", "group_id", m.GroupID, "path", m.LocalPath, "err", ierr)
				continue
			}
			m.InfoHashV2 = manifest.InfoHashV2
			m.InfoHashV1 = manifest.InfoHashV1
			m.LastIndexedAt = manifest.CreatedAt
			_ = repo.UpsertShareMount(ctx, m)
			if _, perr := groupMgr.PublishManifest(ctx, m.GroupID, manifest); perr != nil {
				logger.Warn("reindex watcher: publish manifest failed", "group_id", m.GroupID, "err", perr)
			}
		}
	}, 0, logger)
	if err != nil {
		return fmt.Errorf("start mount watcher: %w", err)
	}
	defer func() {
		if cerr := mountWatcher.Close(); cerr != nil {
			logger.Error("failed closing mount watcher", "err", cerr)
		}
	}()

	// Restore persisted local ShareMounts so seeding resumes across daemon restarts.
	if savedMounts, merr := repo.ListShareMounts(sigCtx, ""); merr == nil {
		for _, m := range savedMounts {
			excludes, _ := repo.ListChildMountsOtherGroups(sigCtx, m.LocalPath, m.GroupID)
			if _, ierr := swarmEngine.IndexAndSeed(sigCtx, data.IndexRequest{
				GroupID:              m.GroupID,
				LocalPath:            m.LocalPath,
				SwarmVisibility:      m.SwarmVisibility,
				GenerateHybrid:       len(m.InfoHashV1) == 20,
				RequestProactiveSeed: m.RequestProactiveSeed,
				ExcludeSubpaths:      excludes,
			}); ierr != nil {
				logger.Warn("failed restoring share mount on startup", "group_id", m.GroupID, "path", m.LocalPath, "err", ierr)
				continue
			}
			_ = mountWatcher.AddMount(indexer.WatchTarget{
				GroupID:         m.GroupID,
				LocalPath:       m.LocalPath,
				ExcludeSubpaths: excludes,
			})
		}
	}

	httpStreamSrv, err := api.NewHTTPStreamServer(swarmEngine, api.HTTPStreamConfig{
		ListenAddr:         cfg.Listen.HTTPStreamAddr,
		AllowedCORSOrigins: cfg.Listen.AllowedCORSOrigins,
		Logger:             logger,
	})
	if err != nil {
		return fmt.Errorf("start http stream server: %w", err)
	}

	grpcSrv, err := api.NewGRPCServer(cfg.Listen.GRPCAddr, host, groupMgr)
	if err != nil {
		_ = httpStreamSrv.Shutdown(context.Background())
		return fmt.Errorf("start grpc server: %w", err)
	}
	grpcSrv.AttachDataPlane(repo, swarmEngine, mountWatcher)
	grpcSrv.AttachSearchAndChannels(searchIdx, channelMgr)
	grpcSrv.AttachContractEngine(contractEngine)
	grpcSrv.SetHTTPStreamBaseURL(httpStreamSrv.BaseURL())
	grpcSrv.SetPrivateBTAddr(authTransport.DirectAddr())
	defer grpcSrv.Stop()

	logger.Info("peerpolisd started",
		"user_id", id.UserID(),
		"peer_id", host.PeerID().String(),
		"grpc_addr", grpcSrv.ListenURI(),
		"http_stream_url", httpStreamSrv.BaseURL(),
		"p2p_addrs", host.FullAddrs(),
		"private_bt_addr", authTransport.DirectAddr(),
		"public_bt_addr", swarmEngine.PublicListenAddr(),
		"data_dir", paths.DataDir,
	)

	eg, gctx := errgroup.WithContext(sigCtx)
	eg.Go(func() error {
		return groupMgr.Run(gctx)
	})
	eg.Go(func() error {
		return contractEngine.Start(gctx)
	})
	eg.Go(func() error {
		return mountWatcher.Run(gctx)
	})
	eg.Go(func() error {
		return grpcSrv.Serve(gctx)
	})
	eg.Go(func() error {
		return httpStreamSrv.Serve(gctx)
	})
	eg.Go(func() error {
		ttl := time.Duration(cfg.Storage.StreamCacheTTLSeconds) * time.Second
		if ttl <= 0 {
			ttl = time.Duration(config.DefaultStreamCacheTTLSeconds) * time.Second
		}
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-gctx.Done():
				return nil
			case <-ticker.C:
				if _, _, cerr := swarmEngine.CleanStreamCache(gctx, ttl, cfg.Storage.StreamCacheMaxBytes); cerr != nil && !errors.Is(cerr, context.Canceled) {
					logger.Warn("stream cache cleanup failed", "err", cerr)
				}
			}
		}
	})

	if err := eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("daemon subsystem error: %w", err)
	}

	logger.Info("peerpolisd shutting down cleanly")
	return nil
}

type groupContextAdapter struct {
	gm *control.GroupManager
}

func (a *groupContextAdapter) GetGroupContext(ctx context.Context, groupID string) (*data.GroupContext, error) {
	group, c, err := a.gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return &data.GroupContext{
		GroupID:     group.GroupID,
		Tier:        group.Tier,
		GroupSecret: group.GroupSecret,
		Contract:    c,
	}, nil
}

type channelSwarmAdapter struct {
	engine *data.SwarmEngine
}

func (a *channelSwarmAdapter) IndexAndSeedForChannel(ctx context.Context, req control.ChannelIndexRequest) (*pbv1.ContentManifest, error) {
	return a.engine.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              req.GroupID,
		LocalPath:            req.LocalPath,
		Title:                req.Title,
		SwarmVisibility:      req.SwarmVisibility,
		GenerateHybrid:       req.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: req.RequestProactiveSeed,
		CreatedAt:            req.CreatedAt,
	})
}

func (a *channelSwarmAdapter) EnsureChannelSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) error {
	_, err := a.engine.EnsurePoolSwarm(ctx, groupID, manifest, destDir)
	return err
}

type contractControlAdapter struct {
	gm *control.GroupManager
}

func (a *contractControlAdapter) OnlineGroupUsers(ctx context.Context, groupID string) ([]string, error) {
	return a.gm.OnlineGroupUsers(ctx, groupID)
}

func (a *contractControlAdapter) ObservedSeeders(groupID string, infoHashV2 []byte, maxAge time.Duration) []contract.ObservedSeeder {
	raw := a.gm.ObservedSeeders(groupID, infoHashV2, maxAge)
	out := make([]contract.ObservedSeeder, 0, len(raw))
	for _, r := range raw {
		out = append(out, contract.ObservedSeeder{
			GroupID:     r.GroupID,
			InfoHashV2:  r.InfoHashV2,
			PeerID:      r.PeerID,
			UserID:      r.UserID,
			DirectAddrs: r.DirectAddrs,
			Timestamp:   r.Timestamp,
		})
	}
	return out
}

func (a *contractControlAdapter) PeerUserID(peerID string) (string, bool) {
	return a.gm.PeerUserID(peerID)
}

func (a *contractControlAdapter) UserPeerIDs(userID string) []string {
	return a.gm.UserPeerIDs(userID)
}

func (a *contractControlAdapter) PublishEvent(ctx context.Context, groupID string, eventType string, payload []byte) (*pbv1.GroupEvent, error) {
	return a.gm.PublishEvent(ctx, groupID, eventType, payload)
}

type contractSwarmAdapter struct {
	engine *data.SwarmEngine
}

type poolSwarmHandleAdapter struct {
	handle data.SwarmHandle
}

func (h *poolSwarmHandleAdapter) WaitComplete(ctx context.Context) error {
	return h.handle.WaitComplete(ctx)
}

func (h *poolSwarmHandleAdapter) Stats() contract.SwarmHealthSnapshot {
	return toContractHealth(h.handle.Stats())
}

func (a *contractSwarmAdapter) EnsurePoolSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) (contract.PoolSwarmHandle, error) {
	h, err := a.engine.EnsurePoolSwarm(ctx, groupID, manifest, destDir)
	if err != nil {
		return nil, err
	}
	return &poolSwarmHandleAdapter{handle: h}, nil
}

func (a *contractSwarmAdapter) AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, libp2pPeerID string, directAddrs []string, isSeeder bool) error {
	return a.engine.AddGroupPeer(ctx, groupID, infoHashV2, data.PeerEndpoint{
		Libp2pPeerID: libp2pPeerID,
		DirectAddrs:  directAddrs,
		IsSeeder:     isSeeder,
	})
}

func (a *contractSwarmAdapter) DropSwarm(ctx context.Context, groupID string, infoHashV2 []byte, deleteData bool) error {
	return a.engine.DropSwarm(ctx, groupID, infoHashV2, deleteData)
}

func (a *contractSwarmAdapter) SwarmHealth(ctx context.Context, groupID string, infoHashV2 []byte) (contract.SwarmHealthSnapshot, error) {
	st, err := a.engine.SwarmHealth(ctx, groupID, infoHashV2)
	if err != nil {
		return contract.SwarmHealthSnapshot{}, err
	}
	return toContractHealth(st), nil
}

func (a *contractSwarmAdapter) DedupBlobPath(piecesRoot []byte) (string, bool) {
	ds := a.engine.DedupStore()
	if ds == nil {
		return "", false
	}
	p, err := ds.BlobPath(piecesRoot)
	if err != nil {
		return "", false
	}
	return p, true
}

func (a *contractSwarmAdapter) ReadDedupBlock(piecesRoot []byte, blockIndex uint32) ([]byte, error) {
	ds := a.engine.DedupStore()
	if ds == nil {
		return nil, os.ErrNotExist
	}
	return ds.ReadBlockFromDisk(piecesRoot, blockIndex)
}

func toContractHealth(st data.SwarmStats) contract.SwarmHealthSnapshot {
	return contract.SwarmHealthSnapshot{
		GroupID:          st.GroupID,
		InfoHashV2Hex:    st.InfoHashV2Hex,
		TotalBytes:       st.TotalBytes,
		CompletedBytes:   st.CompletedBytes,
		BytesUploaded:    st.BytesUploaded,
		BytesDownloaded:  st.BytesDownloaded,
		ActivePeers:      st.ActivePeers,
		ConnectedSeeders: st.ConnectedSeeders,
		IsSeeding:        st.IsSeeding,
		Complete:         st.Complete,
	}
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
