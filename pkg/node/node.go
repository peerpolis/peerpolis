package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/archive"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/httpsource"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/reach"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/session"
	"github.com/peerpolis/peerpolis/internal/source"
	"github.com/peerpolis/peerpolis/internal/storage"
	"github.com/peerpolis/peerpolis/internal/version"
	"github.com/peerpolis/peerpolis/internal/youtubesource"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/sync/errgroup"
)

// Node is an embeddable pure-Go PeerPolis daemon instance (CGO_ENABLED=0).
// It encapsulates all Control Plane, Data Plane, Contract Engine, Search, gRPC,
// and HTTP Range streaming subsystems for peerpolisd and embedded Go/mobile hosts.
type Node struct {
	paths  config.Paths
	cfg    config.Config
	logger *slog.Logger

	identity         *ppcrypto.Identity
	db               *storage.DB
	repo             *storage.Repository
	bandwidthGov     *ppnet.BandwidthGovernor
	networkControls  *networkControls
	host             *control.Host
	groupMgr         *control.GroupManager
	identityMgr      *identity.Manager
	authTransport    *data.AuthTransport
	dedupStore       *data.DedupStore
	swarmEngine      *data.SwarmEngine
	portMapper       *ppnet.Supervisor
	reachability     *reach.Service
	searchIdx        *search.LocalFTSIndex
	ultrapeer        *search.UltrapeerRouter
	channelMgr       *control.ChannelManager
	contractEngine   *contract.Engine
	storageGC        *storage.StorageGC
	integrityAuditor *storage.IntegrityAuditor
	diagCollector    *diag.Collector
	metricsSrv       *diag.MetricsServer
	sessionMgr       *session.Manager
	stremioBridge    *api.StremioBridge
	mountWatcher     *indexer.Watcher
	httpStreamSrv    *api.HTTPStreamServer
	mediaSrv         *api.MediaServer
	remoteSrv        *api.RemoteServer
	remotePlayers    *api.RemotePlayerRegistry
	grpcSrv          *api.GRPCServer
	globalShares     *api.GlobalShareReconciler
	storageCfg       *storage.StorageConfigService
	debridSource     *source.Service
	library          *library.Service
	libraryAuditor   *library.Auditor
	archive          *archive.Service
	youtube          *youtubesource.Service

	archiveMu     sync.RWMutex
	archiveCfg    config.ArchiveConfig
	youtubeMu     sync.RWMutex
	youtubeCfg    config.YouTubeConfig
	libraryMu     sync.RWMutex
	libraryPolicy config.LibraryConfig

	headlessSeedbox         bool
	boundMetricsAddr        string
	ultrapeerBootstrapAddrs []string

	mu        sync.Mutex
	started   bool
	stopped   bool
	runCancel context.CancelFunc
	eg        *errgroup.Group
	waitDone  chan struct{}
	waitErr   error
}

// newPortMappingSupervisor is an unexported test seam so pkg/node tests can
// inject fake gateways/targets without real routers.
var newPortMappingSupervisor = func(cfg ppnet.SupervisorConfig) (*ppnet.Supervisor, error) {
	return ppnet.NewSupervisor(cfg)
}

// New initializes all PeerPolis daemon subsystems and binds the local gRPC and HTTP streaming listeners.
// Call Start(ctx) to launch background loops and begin serving requests, and Stop(ctx) for graceful shutdown.
func New(ctx context.Context, cfg Config) (*Node, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}

	basePaths, err := config.ResolvePaths(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("resolve paths: %w", err)
	}

	fileCfg, err := config.Load(basePaths.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	extraTrackers, err := data.NormalizeExtraTrackers(fileCfg.DataPlane.ExtraTrackers)
	if err != nil {
		return nil, fmt.Errorf("validate data_plane.extra_trackers: %w", err)
	}
	// Milestone 12: optional storage root overrides from config.toml and the embedder.
	if cfg.IgnoreStorageOverrides {
		fileCfg.Storage.PoolDir = ""
		fileCfg.Storage.CacheDir = ""
	}
	if strings.TrimSpace(cfg.PoolDir) != "" {
		fileCfg.Storage.PoolDir = strings.TrimSpace(cfg.PoolDir)
	}
	if strings.TrimSpace(cfg.CacheDir) != "" {
		fileCfg.Storage.CacheDir = strings.TrimSpace(cfg.CacheDir)
	}
	paths, err := config.ResolvePathsWithOverrides(cfg.DataDir, fileCfg.StoragePathOverrides())
	if err != nil {
		return nil, fmt.Errorf("resolve storage paths: %w", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		return nil, fmt.Errorf("ensure directories: %w", err)
	}
	if strings.TrimSpace(cfg.GRPCAddr) != "" {
		fileCfg.Listen.GRPCAddr = strings.TrimSpace(cfg.GRPCAddr)
	} else if _, statErr := os.Stat(basePaths.ConfigPath); errors.Is(statErr, os.ErrNotExist) {
		fileCfg.Listen.GRPCAddr = paths.DefaultGRPCSocketAddr()
	}
	if strings.TrimSpace(cfg.HTTPStreamAddr) != "" {
		fileCfg.Listen.HTTPStreamAddr = strings.TrimSpace(cfg.HTTPStreamAddr)
	}
	if len(cfg.P2PAddrs) > 0 {
		var parsed []string
		for _, a := range cfg.P2PAddrs {
			if trimmed := strings.TrimSpace(a); trimmed != "" {
				parsed = append(parsed, trimmed)
			}
		}
		if len(parsed) > 0 {
			fileCfg.Listen.P2PAddrs = parsed
		}
	}
	if strings.TrimSpace(cfg.PrivateDirectAddr) != "" {
		fileCfg.DataPlane.PrivateDirectAddr = strings.TrimSpace(cfg.PrivateDirectAddr)
	}
	if strings.TrimSpace(cfg.PublicListenAddr) != "" {
		fileCfg.DataPlane.PublicListenAddr = strings.TrimSpace(cfg.PublicListenAddr)
	}
	if cfg.DisablePublicBTNetwork {
		fileCfg.DataPlane.EnablePublicDHT = false
		fileCfg.DataPlane.EnablePublicTrackers = false
		fileCfg.DataPlane.EnablePublicPEX = false
	}
	if cfg.AllowLoopbackDebridHTTP {
		fileCfg.DataPlane.AllowLoopbackDebridHTTP = true
	}
	if cfg.IsUltrapeer {
		fileCfg.Search.IsUltrapeer = true
	}
	if cfg.LargeGroupPeerThreshold > 0 {
		fileCfg.Search.LargeGroupPeerThreshold = cfg.LargeGroupPeerThreshold
	}
	if cfg.QueryTTL > 0 {
		fileCfg.Search.QueryTTL = cfg.QueryTTL
	}
	bootstrapUltrapeers := append([]string(nil), fileCfg.Search.UltrapeerBootstrapAddrs...)
	for _, a := range cfg.UltrapeerBootstrapAddrs {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			bootstrapUltrapeers = append(bootstrapUltrapeers, trimmed)
		}
	}

	headlessSeedbox := cfg.HeadlessSeedbox || fileCfg.Seedbox.Headless
	relayAddrs := mergeTrimmedAddrs(fileCfg.Network.RelayAddrs, cfg.RelayAddrs)
	bootstrapPeers := mergeTrimmedAddrs(fileCfg.Network.BootstrapPeers, cfg.BootstrapPeers)
	metricsAddr := strings.TrimSpace(fileCfg.Network.MetricsAddr)
	if trimmed := strings.TrimSpace(cfg.MetricsAddr); trimmed != "" {
		metricsAddr = trimmed
	}

	// Core M33: apply CLI overrides onto the loaded [network] section, then
	// re-validate so an override can never bypass the same checks as the file.
	networkCfg := fileCfg.Network
	if trimmed := strings.TrimSpace(cfg.ProxyURL); trimmed != "" {
		networkCfg.Proxy.Enabled = true
		networkCfg.Proxy.URL = trimmed
	}
	if cfg.ProxyKillSwitch {
		networkCfg.Proxy.KillSwitch = true
	}
	if cfg.ProxyAllowInbound {
		networkCfg.Proxy.AllowInbound = true
	}
	if trimmed := strings.TrimSpace(cfg.IPFilterMode); trimmed != "" {
		networkCfg.Filter.Mode = trimmed
	}
	if len(cfg.IPFilterCIDRs) > 0 {
		networkCfg.Filter.CIDRs = append(append([]string(nil), networkCfg.Filter.CIDRs...), cfg.IPFilterCIDRs...)
	}
	if trimmed := strings.TrimSpace(cfg.IPFilterFile); trimmed != "" {
		networkCfg.Filter.File = trimmed
	}
	networkCfg.Normalize()
	if err := networkCfg.Validate(); err != nil {
		return nil, fmt.Errorf("network config: %w", err)
	}
	fileCfg.Network = networkCfg

	// Milestone 16: resolve, normalize, and validate port-mapping configuration.
	portMappingCfg := fileCfg.Network
	if trimmed := strings.TrimSpace(cfg.PortMapping); trimmed != "" {
		portMappingCfg.PortMapping = trimmed
	}
	if cfg.PortMappingLeaseSeconds > 0 {
		portMappingCfg.PortMappingLeaseSeconds = cfg.PortMappingLeaseSeconds
	}
	portMappingCfg.Normalize()
	if err := portMappingCfg.Validate(); err != nil {
		return nil, fmt.Errorf("port mapping config: %w", err)
	}
	effectivePortMappingMode, portMappingDisabledReason, err := ppnet.ResolvePortMappingMode(
		portMappingCfg.PortMapping, cfg.DisableNAT, cfg.ForceReachability,
	)
	if err != nil {
		return nil, fmt.Errorf("port mapping config: %w", err)
	}
	fileCfg.Network = portMappingCfg

	// Headless seedbox profile disables desktop-centric defaults (LAN mDNS, CORS origins)
	// and tunes storage/DHT defaults for 24/7 server/NAS/VPS operation.
	enableMDNS := !cfg.DisableMDNS
	if fileCfg.Network.Proxy.Enabled {
		// mDNS is UDP multicast and cannot traverse the proxy; advertising a LAN
		// presence while proxied would invite direct traffic.
		enableMDNS = false
	}
	dhtMode := dht.ModeAuto
	if headlessSeedbox {
		enableMDNS = false
		fileCfg.Listen.AllowedCORSOrigins = nil
		if !cfg.DisableDHT {
			dhtMode = dht.ModeServer
		}
	}

	passphrase := resolvePassphrase(cfg.Passphrase)
	deviceName := resolveDeviceName(cfg.DeviceName)

	id, err := loadOrCreateIdentity(paths, deviceName, []byte(passphrase), logger)
	if err != nil {
		return nil, err
	}

	n := &Node{
		paths:                   paths,
		cfg:                     fileCfg,
		logger:                  logger,
		identity:                id,
		headlessSeedbox:         headlessSeedbox,
		ultrapeerBootstrapAddrs: bootstrapUltrapeers,
	}

	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = n.closeResources(shutCtx)
		}
	}()

	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite db: %w", err)
	}
	n.db = db
	n.repo = storage.NewRepository(db)

	storeUUID, err := storage.EnsureStoreUUID(ctx, n.repo)
	if err != nil {
		return nil, fmt.Errorf("initialize storage ownership: %w", err)
	}
	if err := initializeStorageRoots(ctx, n.repo, paths, storeUUID, id.UserID(), cfg); err != nil {
		return nil, err
	}

	// Milestone 19: the unified content library owns one physical copy per content and
	// seeds pool manifests in place through reference leases. The root must never live
	// inside the daemon pool, stream cache, or manifest store.
	if paths.LibraryDir != "" {
		libraryStore, lerr := library.NewStore(n.db)
		if lerr != nil {
			return nil, fmt.Errorf("init content library store: %w", lerr)
		}
		librarySvc, lerr := library.New(paths.LibraryDir, libraryStore, library.Options{
			StoreUUID: storeUUID,
			UserID:    id.UserID(),
			ProtectedPaths: []string{
				paths.GroupPoolDir,
				paths.StreamCacheDir,
				paths.ManifestsDir,
			},
			PoolDir:    paths.GroupPoolDir,
			ActivePath: func(absPath string) bool { return nodeActiveStoragePath(n, absPath) },
			ShareMounts: func(mountCtx context.Context) ([]string, error) {
				mounts, merr := n.repo.ListShareMounts(mountCtx, "")
				if merr != nil {
					return nil, merr
				}
				out := make([]string, 0, len(mounts))
				for _, mount := range mounts {
					if strings.TrimSpace(mount.LocalPath) != "" {
						out = append(out, mount.LocalPath)
					}
				}
				return out, nil
			},
			Logger: logger,
		})
		if lerr != nil {
			return nil, fmt.Errorf("init content library: %w", lerr)
		}
		n.library = librarySvc
	}

	n.libraryMu.Lock()
	n.libraryPolicy = fileCfg.Library
	n.libraryMu.Unlock()
	n.archiveMu.Lock()
	n.archiveCfg = fileCfg.Archive
	n.archiveMu.Unlock()
	if archiveHTTP, aerr := archiveHTTPClient(fileCfg.Archive); aerr != nil {
		return nil, fmt.Errorf("init archive HTTP client: %w", aerr)
	} else if archiveHTTP != nil {
		archiveStore := archive.NewStore(n.db)
		archiveProvider := archive.NewProvider(archiveHTTP, n.archiveRuntimeConfig, logger)
		n.archive = archive.NewService(ctx, n.archiveConfig, archiveHTTP, archiveProvider, archiveStore, n.library, paths, logger, nil).
			WithConfigApplier(n.setArchiveConfig).
			WithAutoCacheBudget(n.effectiveAutoCacheMaxTotalBytes).
			WithActivePath(func(absPath string) bool { return nodeActiveStoragePath(n, absPath) })
	}

	n.youtubeMu.Lock()
	n.youtubeCfg = fileCfg.YouTube
	n.youtubeMu.Unlock()
	if ytHTTP, yerr := youtubeHTTPClient(fileCfg.YouTube); yerr != nil {
		return nil, fmt.Errorf("init youtube HTTP client: %w", yerr)
	} else {
		ytStore := youtubesource.NewStore(n.db)
		n.youtube = youtubesource.NewService(ctx, n.youtubeConfig, ytHTTP, ytStore, n.library, paths, logger).
			WithConfigApplier(n.setYouTubeConfig).
			WithAutoCacheBudget(n.effectiveAutoCacheMaxTotalBytes).
			WithActivePath(func(absPath string) bool { return nodeActiveStoragePath(n, absPath) })
		if rerr := n.youtube.RecoverInterrupted(ctx); rerr != nil {
			logger.Warn("youtube interrupted job recovery failed", "err", rerr)
		}
	}

	initialBWPolicy := loadInitialBandwidthPolicy(ctx, n.repo, fileCfg.Bandwidth)
	bandwidthGov, err := ppnet.NewBandwidthGovernor(ppnet.BandwidthGovernorConfig{
		InitialPolicy: initialBWPolicy,
		Logger:        logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init bandwidth governor: %w", err)
	}
	n.bandwidthGov = bandwidthGov

	netCtl, err := buildNetworkControls(fileCfg, bandwidthGov, logger)
	if err != nil {
		return nil, err
	}
	n.networkControls = netCtl
	netCtl.startupProbe(ctx, logger)
	// Background loops are stopped by closeResources on shutdown or startup failure.
	netCtl.start(ctx, logger)

	host, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs:       fileCfg.Listen.P2PAddrs,
		IPPreference:      fileCfg.Network.IPPreference,
		EnableMDNS:        enableMDNS,
		EnableDHT:         !cfg.DisableDHT,
		DHTMode:           dhtMode,
		EnableNAT:         !cfg.DisableNAT,
		RelayAddrs:        relayAddrs,
		ForceReachability: cfg.ForceReachability,
		BootstrapPeers:    bootstrapPeers,
		BandwidthGovernor: bandwidthGov,
		ConnectionGater:   cfg.ConnectionGater,
		Proxy:             netCtl.proxy,
		IPFilter:          netCtl.filter,
		Counters:          netCtl.counters,
		Logger:            logger,
	})
	if err != nil {
		return nil, fmt.Errorf("start libp2p host: %w", err)
	}
	n.host = host

	groupMgr, err := control.NewGroupManager(ctx, host, n.repo, control.GroupManagerConfig{
		AutoEnsureSelfGroup: true,
		Logger:              logger,
	})
	if err != nil {
		return nil, fmt.Errorf("start group manager: %w", err)
	}
	n.groupMgr = groupMgr

	if err := identity.EnsureLocalDeviceRecorded(ctx, id, n.repo); err != nil {
		return nil, fmt.Errorf("record local device: %w", err)
	}

	identityMgr, err := identity.NewManager(host.Raw(), id, n.repo, identity.ManagerConfig{
		Paths:      paths,
		Passphrase: []byte(passphrase),
		Bridge:     &identityControlBridge{host: host, gm: groupMgr},
		Logger:     logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init identity manager: %w", err)
	}
	n.identityMgr = identityMgr

	privateDirectAddr := fileCfg.DataPlane.PrivateDirectAddr
	if netCtl.proxyActive() {
		// A proxied daemon must not expose or use a direct private-plane socket.
		privateDirectAddr = ""
	}
	authTransport, err := data.NewAuthTransport(host.Raw(), data.AuthTransportConfig{
		DirectListenAddr: privateDirectAddr,
		ProxyOnly:        netCtl.proxyActive(),
		Limits:           netCtl.limits,
		Logger:           logger,
	})
	if err != nil {
		return nil, fmt.Errorf("start auth transport: %w", err)
	}
	n.authTransport = authTransport

	dedupStore, err := data.NewDedupStore(paths.GroupPoolDir)
	if err != nil {
		return nil, fmt.Errorf("init dedup store: %w", err)
	}
	n.dedupStore = dedupStore

	swarmEngine, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:                  id,
		ManifestsDir:              paths.ManifestsDir,
		StreamCacheDir:            paths.StreamCacheDir,
		DedupStore:                dedupStore,
		Auth:                      authTransport,
		Groups:                    &groupContextAdapter{gm: groupMgr},
		StreamCatalog:             api.NewStreamCatalogAdapter(n.repo, groupMgr),
		PublishPEX:                groupMgr.PublishPrivatePEX,
		Logger:                    logger,
		PublicListenAddr:          fileCfg.DataPlane.PublicListenAddr,
		EnablePublicDHT:           fileCfg.DataPlane.EnablePublicDHT && !cfg.DisableDHT,
		EnablePublicTrackers:      fileCfg.DataPlane.EnablePublicTrackers,
		EnablePublicPEX:           fileCfg.DataPlane.EnablePublicPEX,
		ExtraTrackers:             extraTrackers,
		DisablePublicUTP:          cfg.DisablePublicBTNetwork,
		DisablePublicIPv6:         cfg.DisablePublicBTNetwork,
		UploadRateLimiter:         bandwidthGov.TorrentUploadLimiter(),
		DownloadRateLimiter:       bandwidthGov.TorrentDownloadLimiter(),
		AllowLoopbackDebridHTTP:   fileCfg.DataPlane.AllowLoopbackDebridHTTP,
		TransferTelemetryInterval: cfg.TransferTelemetryInterval,
		OpenQueueMaxWait:          openQueueWait(fileCfg.Transfer),
		OpenQueueMaxDepth:         openQueueDepth(fileCfg.Transfer),
		Proxy:                     netCtl.proxy,
		IPFilter:                  netCtl.filter,
		NetworkLimits:             netCtl.limits,
		NetCounters:               netCtl.counters,
		Library:                   libraryResolverOrNil(n.library),
		FillPromotion:             fillPromotionPolicy(fileCfg.Library),
		FillPromotionSink:         fillPromotionSinkOrNil(n.library),
		FillPromotionActivePath:   func(absPath string) bool { return nodeActiveStoragePath(n, absPath) },
	})
	if err != nil {
		return nil, fmt.Errorf("start swarm engine: %w", err)
	}
	n.swarmEngine = swarmEngine
	if n.library != nil {
		n.library.SetSeedActivityProvider(swarmEngine.LibrarySeedActive)
	}
	// Core M33: install the configured seed goals and bounded open queue, then
	// evaluate once so a goal already met at startup pauses before seeding begins.
	if err := swarmEngine.SetSeedGoalPolicy(seedGoalPolicy(fileCfg.Transfer.SeedGoals)); err != nil {
		return nil, fmt.Errorf("init seed goals: %w", err)
	}
	if wait, depth := openQueuePolicy(fileCfg.Transfer); wait > 0 {
		swarmEngine.SetOpenQueuePolicy(wait, depth)
	}
	if n.archive != nil {
		n.archive.WithTorrentDownloader(&archiveTorrentDownloader{engine: swarmEngine})
		go func() {
			if err := n.archive.ResumeSeeds(ctx); err != nil {
				logger.Warn("archive seed resume failed", "err", err)
			}
		}()
	}

	// Milestone 18.1: durable lifecycle store (migration 009). It backs
	// ListDebridSourceRequests and makes restart recovery truthful.
	sourceStore, err := source.NewSQLStore(db.SQL())
	if err != nil {
		return nil, fmt.Errorf("init debrid source store: %w", err)
	}

	// Milestone 18: optional owner-account Debrid source role. The role is inert
	// unless [source].enabled is true; the provider key never enters the daemon.
	sourceSvc, err := source.New(source.Config{
		Enabled:                  fileCfg.Source.Enabled,
		Policy:                   fileCfg.Source.Policy,
		Allowlist:                append([]string(nil), fileCfg.Source.Allowlist...),
		MaxFileBytes:             fileCfg.Source.MaxFileBytes,
		MaxConcurrentFills:       fileCfg.Source.MaxConcurrentFills,
		QueueSize:                fileCfg.Source.QueueSize,
		RequestsPerMinute:        fileCfg.Source.RequestsPerMinute,
		MaxRequestsPerDay:        fileCfg.Source.MaxRequestsPerDay,
		DailyBudgetBytes:         fileCfg.Source.DailyBudgetBytes,
		DailyMaxFills:            fileCfg.Source.DailyMaxFills,
		RetentionSeconds:         fileCfg.Source.RetentionSeconds,
		MaxCacheBytes:            fileCfg.Source.MaxCacheBytes,
		FillTimeoutSeconds:       fileCfg.Source.FillTimeoutSeconds,
		VerificationGraceSeconds: fileCfg.Source.VerificationGraceSeconds,
		HistoryRetentionSeconds:  fileCfg.Source.HistoryRetentionSeconds,
		HistoryMaxEntries:        fileCfg.Source.HistoryMaxEntries,
		DiscoverGlobal:           fileCfg.Source.DiscoverGlobal,
		AdvertiseGlobal:          fileCfg.Source.AdvertiseGlobal,
		DiscoveryGroups:          append([]string(nil), fileCfg.Source.DiscoveryGroups...),
		AdvertiseGroups:          append([]string(nil), fileCfg.Source.AdvertiseGroups...),
	}, source.Deps{
		Host:         host,
		Identity:     id,
		Transfers:    swarmEngine.TransferTracker(),
		Retention:    swarmEngine,
		ManifestsDir: paths.ManifestsDir,
		PublicBTAddrs: func() []string {
			return sourceHintAddrs(swarmEngine.PublicListenAddr())
		},
		Logger:            logger,
		MetaInfo:          swarmEngine,
		CloseTransfer:     swarmEngine.CloseTransfer,
		Store:             sourceStore,
		Groups:            groupMgr,
		LibraryFillLookup: swarmEngine.LibraryFillLookup,
		SeedFromLibrary: func(ctx context.Context, infoHashHex string, fileIndex int) error {
			return swarmEngine.SeedFromLibraryFile(ctx, data.ExternalTorrentRequest{InfoHash: infoHashHex}, fileIndex)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("init debrid source role: %w", err)
	}
	sourceSvc.Start()
	n.debridSource = sourceSvc

	// Milestone 16: construct the unified port-mapping supervisor (no network
	// I/O here; it starts with the rest of the daemon in Start).
	portMapper, err := newPortMappingSupervisor(ppnet.SupervisorConfig{
		Mode:           effectivePortMappingMode,
		DisabledReason: portMappingDisabledReason,
		Lease:          time.Duration(portMappingCfg.PortMappingLeaseSeconds) * time.Second,
		Targets:        newPortMappingTargetSource(host, swarmEngine, !cfg.DisablePublicBTNetwork),
		Discoverers:    ppnet.DefaultDiscoverers(effectivePortMappingMode, nil, nil, 0, 0),
		Logger:         logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init port mapping supervisor: %w", err)
	}
	n.portMapper = portMapper
	host.AttachPortMapping(portMapper)

	// Milestone 16.1: bounded port reachability self-test. The prober side is
	// served by default (it only dials the caller's own observed IP) and is
	// disabled when reachability is forced private.
	reachSvc, err := reach.New(reach.Config{
		Host:          host,
		Identity:      id,
		PortMapping:   portMapper,
		Accepts:       swarmEngine.PublicBTAcceptTrace(),
		Logger:        logger,
		ProberEnabled: portMappingDisabledReason != ppnet.PortMappingDisabledForcedPrivate,
	})
	if err != nil {
		return nil, fmt.Errorf("init port reachability self-test: %w", err)
	}
	reachSvc.Start()
	n.reachability = reachSvc

	groupMgr.SetPrivatePEXHandler(func(pctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		if perr := swarmEngine.AddGroupPeer(pctx, ann.GroupId, ann.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId,
			DirectAddrs:  ann.DirectAddrs,
			IsSeeder:     ann.IsSeeder,
		}); perr != nil {
			logger.Debug("add group peer from private pex failed", "group_id", ann.GroupId, "err", perr)
		}
	})

	searchIdx, err := search.NewLocalFTSIndex(n.repo)
	if err != nil {
		return nil, fmt.Errorf("init search index: %w", err)
	}
	n.searchIdx = searchIdx

	ultrapeer, err := search.NewUltrapeerRouter(host.Raw(), id, n.repo, search.UltrapeerConfig{
		IsUltrapeer:             fileCfg.Search.IsUltrapeer,
		DefaultTTL:              fileCfg.Search.QueryTTL,
		LargeGroupPeerThreshold: fileCfg.Search.LargeGroupPeerThreshold,
		GroupPeers:              &ultrapeerGroupAdapter{gm: groupMgr},
		Logger:                  logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init ultrapeer router: %w", err)
	}
	n.ultrapeer = ultrapeer
	searchIdx.SetFederatedSearcher(ultrapeer)
	groupMgr.SetCatalogIndexer(searchIdx)

	channelMgr, err := control.NewChannelManager(groupMgr, n.repo, control.ChannelManagerConfig{
		GroupPoolDir:          paths.GroupPoolDir,
		Swarm:                 &channelSwarmAdapter{engine: swarmEngine},
		Logger:                logger,
		DisableDirectAutoSeed: true,
	})
	if err != nil {
		return nil, fmt.Errorf("init channel service: %w", err)
	}
	n.channelMgr = channelMgr

	contractEngine, err := contract.NewEngine(
		host.Raw(),
		id,
		n.repo,
		&contractControlAdapter{gm: groupMgr},
		&contractSwarmAdapter{engine: swarmEngine},
		contract.EngineConfig{
			GroupPoolDir:       paths.GroupPoolDir,
			Library:            n.library,
			HeadlessSeedbox:    headlessSeedbox,
			MaxConcurrentPulls: fileCfg.Seedbox.ProactiveSeedConcurrency,
			Logger:             logger,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init contract engine: %w", err)
	}
	n.contractEngine = contractEngine

	streamCacheTTL := time.Duration(fileCfg.Storage.StreamCacheTTLSeconds) * time.Second
	if streamCacheTTL <= 0 {
		streamCacheTTL = time.Duration(config.DefaultStreamCacheTTLSeconds) * time.Second
	}
	gcInterval := cfg.GCInterval
	if gcInterval <= 0 {
		if fileCfg.Seedbox.GCIntervalSeconds > 0 {
			gcInterval = time.Duration(fileCfg.Seedbox.GCIntervalSeconds) * time.Second
		} else if headlessSeedbox {
			gcInterval = storage.DefaultSeedboxGCInterval
		} else {
			gcInterval = storage.DefaultGCInterval
		}
	}
	storageGC, err := storage.NewStorageGC(n.repo, storage.GCConfig{
		GroupPoolDir:        paths.GroupPoolDir,
		StreamCacheDir:      paths.StreamCacheDir,
		ManifestsDir:        paths.ManifestsDir,
		LibraryDir:          paths.LibraryDir,
		StreamCacheMaxAge:   streamCacheTTL,
		StreamCacheMaxBytes: fileCfg.Storage.StreamCacheMaxBytes,
		GracePeriod:         cfg.GCGracePeriod,
		DisableGracePeriod:  cfg.DisableGCGrace,
		StoreUUID:           storeUUID,
		RequireMarker:       true,
		Interval:            gcInterval,
		Cleaner:             swarmEngine,
		Tracker:             &activeStorageTrackerAdapter{engine: swarmEngine},
		Logger:              logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init storage gc: %w", err)
	}
	n.storageGC = storageGC

	if n.library != nil {
		libraryAuditor, aerr := library.NewAuditor(library.AuditorConfig{
			Service:  n.library,
			Staging:  storageGC,
			Interval: time.Duration(fileCfg.Library.AuditIntervalSeconds) * time.Second,
			ShareMounts: func(auditCtx context.Context) ([]string, error) {
				mounts, merr := n.repo.ListShareMounts(auditCtx, "")
				if merr != nil {
					return nil, merr
				}
				out := make([]string, 0, len(mounts))
				for _, mount := range mounts {
					if strings.TrimSpace(mount.LocalPath) != "" {
						out = append(out, mount.LocalPath)
					}
				}
				return out, nil
			},
			Logger: logger,
		})
		if aerr != nil {
			return nil, fmt.Errorf("init library auditor: %w", aerr)
		}
		n.libraryAuditor = libraryAuditor
	}

	auditInterval := cfg.AuditInterval
	if auditInterval <= 0 {
		if fileCfg.Seedbox.AuditIntervalSeconds > 0 {
			auditInterval = time.Duration(fileCfg.Seedbox.AuditIntervalSeconds) * time.Second
		} else if headlessSeedbox {
			auditInterval = storage.DefaultSeedboxIntegrityAuditInterval
		} else {
			auditInterval = storage.DefaultIntegrityAuditInterval
		}
	}
	integrityAuditor, err := storage.NewIntegrityAuditor(n.repo, storage.IntegrityAuditConfig{
		GroupPoolDir:   paths.GroupPoolDir,
		StreamCacheDir: paths.StreamCacheDir,
		ManifestsDir:   paths.ManifestsDir,
		Interval:       auditInterval,
		RepairBridge: &swarmRepairBridgeAdapter{
			repo:         n.repo,
			gm:           groupMgr,
			engine:       swarmEngine,
			groupPoolDir: paths.GroupPoolDir,
		},
		Logger: logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init integrity auditor: %w", err)
	}
	n.integrityAuditor = integrityAuditor

	diagCollector := diag.NewCollector(diag.CollectorConfig{
		Network:         host,
		Search:          ultrapeer,
		Data:            &dataTelemetryAdapter{engine: swarmEngine},
		Connections:     connectionTelemetryAdapter{host: host},
		Trackers:        trackerTelemetryAdapter{engine: swarmEngine},
		Reachability:    reachSvc,
		Bandwidth:       bandwidthGov,
		Storage:         &storageTelemetryAdapter{gc: storageGC, repo: n.repo},
		Library:         &libraryTelemetryAdapter{node: n},
		YouTube:         &youtubeTelemetryAdapter{node: n},
		DisplayMetadata: n.repo,
		HeadlessSeedbox: headlessSeedbox,
		MetricsAddrFunc: n.MetricsAddr,
	})
	n.diagCollector = diagCollector

	if metricsAddr != "" {
		metricsSrv, err := diag.NewMetricsServer(diag.MetricsConfig{
			ListenAddr: metricsAddr,
			Renderer: func(rctx context.Context) (string, error) {
				snap, serr := diagCollector.SnapshotPage(rctx, diag.PageOptions{
					ConnectionsLimit: diag.MaxConnectionsLimit,
					TrackersLimit:    diag.MaxTrackersLimit,
				})
				if serr != nil {
					return "", serr
				}
				return diag.RenderNodeMetrics(snap), nil
			},
			Logger: logger,
		})
		if err != nil {
			return nil, fmt.Errorf("start loopback metrics server: %w", err)
		}
		n.metricsSrv = metricsSrv
		n.boundMetricsAddr = metricsSrv.Addr()
	}

	groupMgr.SetEventHook(contractEngine.HandleGroupEvent)
	authTransport.SetPeerAdmissionFunc(func(pctx context.Context, groupID string, remotePeerID string) (bool, error) {
		if groupMgr.IsPeerRevoked(pctx, remotePeerID) {
			return false, nil
		}
		return contractEngine.ValidatePeerDownloadAllowed(pctx, groupID, remotePeerID)
	})

	var globalReconciler *api.GlobalShareReconciler
	mountWatcher, err := indexer.NewWatcher(func(wctx context.Context, target indexer.WatchTarget) {
		mounts, merr := n.repo.ListShareMounts(wctx, target.GroupID)
		if merr != nil {
			logger.Warn("reindex watcher: list share mounts failed", "group_id", target.GroupID, "err", merr)
			return
		}
		for _, m := range mounts {
			if m.LocalPath != target.LocalPath {
				continue
			}
			if m.GlobalShareID != "" {
				if globalReconciler != nil {
					globalReconciler.EnqueueGroup(m.GroupID)
				}
				continue
			}
			excludes, _ := n.repo.ListChildMountsOtherGroups(wctx, m.LocalPath, m.GroupID)
			manifest, ierr := swarmEngine.IndexAndSeed(wctx, data.IndexRequest{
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
			_ = n.repo.UpsertShareMount(wctx, m)
			if _, perr := groupMgr.PublishManifest(wctx, m.GroupID, manifest); perr != nil {
				logger.Warn("reindex watcher: publish manifest failed", "group_id", m.GroupID, "err", perr)
			}
		}
	}, 0, logger)
	if err != nil {
		return nil, fmt.Errorf("start mount watcher: %w", err)
	}
	n.mountWatcher = mountWatcher

	globalReconciler, err = api.NewGlobalShareReconciler(api.GlobalShareReconcilerConfig{
		Repo:           n.repo,
		Groups:         groupMgr,
		Swarm:          swarmEngine,
		Watcher:        mountWatcher,
		LocalUserID:    id.UserID(),
		ProtectedPaths: protectedSharePaths(paths),
		RetryInterval:  cfg.GlobalShareReconcileInterval,
		Logger:         logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init global share reconciler: %w", err)
	}
	n.globalShares = globalReconciler
	groupMgr.SetGroupLifecycleHook(globalReconciler.OnGroupJoined)
	groupMgr.SetEventHook(func(hctx context.Context, gid string, ev *pbv1.GroupEvent) {
		contractEngine.HandleGroupEvent(hctx, gid, ev)
		globalReconciler.HandleGroupEvent(hctx, gid, ev)
	})

	// Restore persisted local ShareMounts so seeding resumes across restarts.
	if savedMounts, merr := n.repo.ListShareMounts(ctx, ""); merr == nil {
		for _, m := range savedMounts {
			if m.GlobalShareID != "" {
				continue
			}
			excludes, _ := n.repo.ListChildMountsOtherGroups(ctx, m.LocalPath, m.GroupID)
			if _, ierr := swarmEngine.IndexAndSeed(ctx, data.IndexRequest{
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
		ListenAddr:         fileCfg.Listen.HTTPStreamAddr,
		AllowedCORSOrigins: fileCfg.Listen.AllowedCORSOrigins,
		Logger:             logger,
	})
	if err != nil {
		return nil, fmt.Errorf("start http stream server: %w", err)
	}
	n.httpStreamSrv = httpStreamSrv
	if n.archive != nil {
		n.archive.SetStreamBaseURL(httpStreamSrv.BaseURL())
		httpStreamSrv.AttachArchiveStream(n.archive)
	}
	if n.youtube != nil {
		n.youtube.SetStreamBaseURL(httpStreamSrv.BaseURL())
		httpStreamSrv.AttachYouTubeStream(n.youtube)
	}

	enableStremio := cfg.EnableStremioBridge || fileCfg.Stremio.Enabled
	stremioToken := strings.TrimSpace(cfg.StremioToken)
	if stremioToken == "" {
		stremioToken = strings.TrimSpace(fileCfg.Stremio.Token)
	}
	stremioBridge, err := api.NewStremioBridge(api.NewRepositoryStremioCatalog(n.repo), api.StremioBridgeConfig{
		Enabled: enableStremio,
		Token:   stremioToken,
		BaseURL: httpStreamSrv.BaseURL(),
		Logger:  logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init stremio bridge: %w", err)
	}
	if err := httpStreamSrv.AttachStremioBridge(stremioBridge); err != nil {
		return nil, fmt.Errorf("attach stremio bridge: %w", err)
	}
	n.stremioBridge = stremioBridge

	enableMediaServer := cfg.EnableMediaServer || fileCfg.MediaServer.Enabled
	if cfg.DisableMediaServer {
		enableMediaServer = false
	}
	if enableMediaServer && n.library == nil {
		// The media server is enabled by default for casting, but a daemon with no
		// library root has nothing to serve; skip it instead of failing startup.
		logger.Warn("media server enabled but no library root configured; skipping")
		enableMediaServer = false
	}
	if enableMediaServer {
		mediaBind := strings.TrimSpace(cfg.MediaServerBind)
		if mediaBind == "" {
			mediaBind = fileCfg.MediaServer.Bind
		}
		mediaSrv, merr := api.NewMediaServer(api.MediaServerOptions{
			Bind:                    mediaBind,
			AllowLAN:                cfg.MediaServerAllowLAN || fileCfg.MediaServer.AllowLAN,
			DLNA:                    cfg.MediaServerDLNA || fileCfg.MediaServer.DLNA,
			Subsonic:                fileCfg.MediaServer.Subsonic,
			Username:                fileCfg.MediaServer.Username,
			PasswordSealed:          fileCfg.MediaServer.PasswordSealed,
			KeyFile:                 fileCfg.MediaServer.KeyFile,
			ConfigDir:               filepath.Dir(paths.ConfigPath),
			DisplayName:             fileCfg.MediaServer.DisplayName,
			AllowCIDRs:              fileCfg.MediaServer.AllowCIDRs,
			MaxStreams:              fileCfg.MediaServer.MaxStreams,
			MaxStreamsPerClient:     fileCfg.MediaServer.MaxStreamsPerClient,
			MaxAPIRequestsPerClient: fileCfg.MediaServer.MaxAPIRequestsPerClient,
			ArtMaxBytes:             fileCfg.MediaServer.ArtMaxBytes,
			DeviceID:                id.DeviceID(),
			Library:                 api.NewLibraryMediaSource(n.library),
			Logger:                  logger,
			StreamBaseURL:           httpStreamSrv.BaseURL(),
		})
		if merr != nil {
			return nil, fmt.Errorf("start media server: %w", merr)
		}
		n.mediaSrv = mediaSrv
		warnMediaServerShareMountOverlap(ctx, n.repo, n.library.Root(), logger)
		msStatus := mediaSrv.Status()
		diagCollector.SetMediaServer(mediaSrv)
		logger.Info("media server enabled",
			"bind", msStatus.Bind,
			"lan_urls", msStatus.LANURLs,
			"dlna", msStatus.DLNAEnabled,
			"subsonic", msStatus.SubsonicEnabled,
			"credential_configured", msStatus.CredentialConfigured,
		)
	}

	remoteTokens, rterr := api.NewRemoteTokenService(n.repo, nil, logger, fileCfg.Remote.AuditRetention)
	if rterr != nil {
		return nil, fmt.Errorf("init remote tokens: %w", rterr)
	}
	// Core M38: player presence, consent, lease and offline queue live only in
	// memory. The registry exists even when the console is disabled so the
	// capability probe reports enabled=false instead of Unimplemented.
	remotePlayers := api.NewRemotePlayerRegistry(nil, logger)
	remotePlayers.SetAudit(func(ctx context.Context, tokenID, action, target, result string) {
		_ = remoteTokens.Record(ctx, tokenID, api.RemoteAuditEntry{Action: action, Target: target, Result: result})
	})
	remoteTokens.SetRevokeHook(remotePlayers.RevokeController)
	n.remotePlayers = remotePlayers

	sessionMgr, err := session.NewManager(
		host.PubSub(),
		host.PeerID(),
		id,
		&sessionGroupDirectoryAdapter{repo: n.repo},
		session.ManagerConfig{
			HeartbeatInterval: cfg.SessionHeartbeatInterval,
			ParticipantTTL:    cfg.SessionParticipantTTL,
			Logger:            logger,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init session manager: %w", err)
	}
	n.sessionMgr = sessionMgr

	grpcSrv, err := api.NewGRPCServer(fileCfg.Listen.GRPCAddr, host, groupMgr)
	if err != nil {
		return nil, fmt.Errorf("start grpc server: %w", err)
	}
	grpcSrv.AttachDataPlane(n.repo, swarmEngine, mountWatcher)
	if n.mediaSrv != nil {
		grpcSrv.AttachMediaServer(n.mediaSrv)
	}
	grpcSrv.AttachSearchAndChannels(searchIdx, channelMgr)
	grpcSrv.AttachUltrapeer(ultrapeer)
	grpcSrv.AttachContractEngine(contractEngine)
	grpcSrv.AttachIdentityManager(identityMgr)
	grpcSrv.AttachBandwidthGovernor(bandwidthGov)
	grpcSrv.AttachNetworkControls(netCtl.apiControls(swarmEngine))
	grpcSrv.AttachNetworkIPPreference(
		func() string { return n.cfg.Network.IPPreference },
		func(pref string) error {
			n.cfg.Network.IPPreference = pref
			return config.Save(n.paths.ConfigPath, n.cfg)
		},
	)
	diagCollector.SetNetworkControls(grpcSrv)
	grpcSrv.AttachStorageHygiene(storageGC, integrityAuditor)
	grpcSrv.AttachDebridSource(sourceSvc, paths.ConfigPath)
	grpcSrv.AttachDiagnostics(diagCollector)
	grpcSrv.AttachReachability(reachSvc)
	grpcSrv.AttachSessionManager(sessionMgr)
	grpcSrv.AttachRemotePlayers(remotePlayers)
	grpcSrv.AttachStremioBridge(stremioBridge)
	grpcSrv.SetHTTPStreamBaseURL(httpStreamSrv.BaseURL())
	grpcSrv.SetPrivateBTAddr(authTransport.DirectAddr())
	grpcSrv.AttachGlobalShares(globalReconciler)
	grpcSrv.AttachLibrary(n.library, paths.ConfigPath, fileCfg.Library)
	grpcSrv.AttachLibraryAuditor(n.libraryAuditor)
	grpcSrv.SetLibraryPolicyApplier(n.applyLibraryPolicy)
	if n.archive != nil {
		grpcSrv.AttachArchive(n.archive, paths.ConfigPath)
	}
	if n.youtube != nil {
		grpcSrv.AttachYouTube(n.youtube, paths.ConfigPath)
	}
	grpcSrv.SetProtectedPaths(protectedSharePaths(paths))

	enableRemote := cfg.EnableRemoteControl || fileCfg.Remote.Enabled
	if cfg.DisableRemoteControl {
		enableRemote = false
	}
	if enableRemote {
		remoteBind := strings.TrimSpace(cfg.RemoteControlBind)
		if remoteBind == "" {
			remoteBind = fileCfg.Remote.Bind
		}
		remoteCert := strings.TrimSpace(cfg.RemoteControlTLSCert)
		if remoteCert == "" {
			remoteCert = fileCfg.Remote.TLSCert
		}
		remoteKey := strings.TrimSpace(cfg.RemoteControlTLSKey)
		if remoteKey == "" {
			remoteKey = fileCfg.Remote.TLSKey
		}
		remoteSrv, rerr := api.NewRemoteServer(api.RemoteServerOptions{
			Bind:                  remoteBind,
			AllowLAN:              cfg.RemoteControlAllowLAN || fileCfg.Remote.AllowLAN,
			AllowWildcardBind:     fileCfg.Remote.AllowWildcardBind,
			AllowCIDRs:            fileCfg.Remote.AllowCIDRs,
			AllowedHosts:          fileCfg.Remote.AllowedHosts,
			TLSCert:               remoteCert,
			TLSKey:                remoteKey,
			TrustForwardedHeaders: fileCfg.Remote.TrustForwardedHeaders,
			RequestTimeout:        time.Duration(fileCfg.Remote.RequestTimeoutSeconds) * time.Second,
			MaxBodyBytes:          fileCfg.Remote.MaxBodyBytes,
			RequestsPerSecond:     fileCfg.Remote.RequestsPerSecond,
			RequestsBurst:         fileCfg.Remote.RequestsBurst,
			AuthFailuresPerMinute: fileCfg.Remote.AuthFailuresPerMinute,
			TicketTTL:             time.Duration(fileCfg.Remote.TicketTTLSeconds) * time.Second,
			MaxStreams:            fileCfg.Remote.MaxStreams,
			MaxStreamsPerClient:   fileCfg.Remote.MaxStreamsPerClient,
			Daemon:                grpcSrv,
			Library:               api.NewLibraryMediaSource(n.library),
			Tokens:                remoteTokens,
			Players:               remotePlayers,
			Logger:                logger,
		})
		if rerr != nil {
			return nil, fmt.Errorf("start remote control: %w", rerr)
		}
		n.remoteSrv = remoteSrv
		grpcSrv.AttachRemoteControl(remoteTokens, remoteSrv)
		diagCollector.SetRemoteControl(remoteSrv)
		rsStatus := remoteSrv.Status()
		logger.Info("remote control enabled",
			"bind", rsStatus.Bind,
			"lan_urls", rsStatus.LANURLs,
			"tls", rsStatus.TLSEnabled,
			"tokens_active", rsStatus.TokensActive,
		)
		if rsStatus.LANExposed && !rsStatus.TLSEnabled {
			logger.Warn("remote control API is reachable on the LAN over unencrypted HTTP",
				"bind", rsStatus.Bind,
				"urls", rsStatus.LANURLs,
				"mitigation", "configure [remote].tls_cert/tls_key or put the console behind a TLS reverse proxy",
			)
		}
		if fileCfg.Remote.TrustForwardedHeaders {
			logger.Warn("remote control trusts X-Forwarded-For from loopback peers",
				"hint", "only enable this when a local reverse proxy strips client-supplied headers",
			)
		}
	} else {
		grpcSrv.AttachRemoteControl(remoteTokens, nil)
	}

	storageCfgSvc, err := storage.NewStorageConfigService(storage.StorageConfigServiceConfig{
		ActivePaths: paths,
		ConfigPath:  paths.ConfigPath,
		StoreUUID:   storeUUID,
		LocalUserID: id.UserID(),
		Repo:        n.repo,
		Logger:      logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init storage config service: %w", err)
	}
	n.storageCfg = storageCfgSvc
	grpcSrv.AttachStorageConfig(storageCfgSvc)
	n.grpcSrv = grpcSrv

	// Materialize global shares best-effort before serving; failures stay visible via ListGlobalShareMounts.
	if _, rerr := globalReconciler.ReconcileAll(ctx); rerr != nil {
		logger.Warn("initial global share reconcile failed", "err", rerr)
	}

	cleanupOnErr = false
	return n, nil
}

// Start launches all background daemon subsystems (Control Plane, Contract Engine, Mount Watcher,
// Ultrapeer Router, gRPC server, HTTP Range streaming server, and stream-cache cleaner) under an
// errgroup and returns once the node is live and serving requests.
func (n *Node) Start(ctx context.Context) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return errors.New("start node: node is already stopped")
	}
	if n.started {
		n.mu.Unlock()
		return errors.New("start node: node is already started")
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	eg, gctx := errgroup.WithContext(runCtx)
	waitDone := make(chan struct{})

	n.started = true
	n.runCancel = runCancel
	n.eg = eg
	n.waitDone = waitDone
	n.mu.Unlock()

	// Tie caller ctx cancellation into runCancel if caller cancels before Stop.
	if ctx != nil && ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				runCancel()
			case <-waitDone:
			}
		}()
	}

	// Best-effort connect configured Ultrapeer bootstrap peers.
	for _, addrStr := range n.ultrapeerBootstrapAddrs {
		dialCtx, dialCancel := context.WithTimeout(gctx, 5*time.Second)
		if _, err := n.ultrapeer.ConnectAndAddUltrapeer(dialCtx, addrStr); err != nil {
			n.logger.Debug("ultrapeer bootstrap connect failed", "addr", addrStr, "err", err)
		}
		dialCancel()
	}

	eg.Go(func() error {
		return n.groupMgr.Run(gctx)
	})
	eg.Go(func() error {
		return n.contractEngine.Start(gctx)
	})
	eg.Go(func() error {
		return n.mountWatcher.Run(gctx)
	})
	if n.globalShares != nil {
		eg.Go(func() error {
			return n.globalShares.Run(gctx)
		})
	}
	eg.Go(func() error {
		return n.ultrapeer.Run(gctx)
	})
	eg.Go(func() error {
		return n.grpcSrv.Serve(gctx)
	})
	eg.Go(func() error {
		return n.httpStreamSrv.Serve(gctx)
	})
	if n.mediaSrv != nil {
		eg.Go(func() error {
			return n.mediaSrv.Serve(gctx)
		})
	}
	if n.remoteSrv != nil {
		eg.Go(func() error {
			return n.remoteSrv.Serve(gctx)
		})
	}
	eg.Go(func() error {
		return n.swarmEngine.RunTransferTelemetry(gctx)
	})
	eg.Go(func() error {
		rctx, cancel := context.WithTimeout(gctx, 30*time.Second)
		defer cancel()
		if err := n.swarmEngine.ReconcileLibraryExternalSeeds(rctx); err != nil && !errors.Is(err, context.Canceled) {
			n.logger.Debug("startup library seed reconcile failed", "err", err)
		}
		return nil
	})
	if n.bandwidthGov != nil {
		eg.Go(func() error {
			return n.bandwidthGov.Run(gctx)
		})
	}
	if n.portMapper != nil {
		eg.Go(func() error {
			return n.portMapper.Run(gctx)
		})
	}
	if n.storageGC != nil {
		eg.Go(func() error {
			return n.storageGC.Run(gctx)
		})
	}
	if n.integrityAuditor != nil {
		eg.Go(func() error {
			return n.integrityAuditor.Run(gctx)
		})
	}
	if n.libraryAuditor != nil && n.libraryAuditor.Enabled() {
		eg.Go(func() error {
			return n.libraryAuditor.Run(gctx)
		})
	}
	if n.metricsSrv != nil {
		eg.Go(func() error {
			return n.metricsSrv.Serve(gctx)
		})
	}
	if n.sessionMgr != nil {
		eg.Go(func() error {
			return n.sessionMgr.Run(gctx)
		})
	}
	eg.Go(func() error {
		ttl := time.Duration(n.cfg.Storage.StreamCacheTTLSeconds) * time.Second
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
				if _, _, cerr := n.swarmEngine.CleanStreamCache(gctx, ttl, n.cfg.Storage.StreamCacheMaxBytes); cerr != nil && !errors.Is(cerr, context.Canceled) {
					n.logger.Warn("stream cache cleanup failed", "err", cerr)
				}
				rctx, cancel := context.WithTimeout(gctx, 30*time.Second)
				if rerr := n.swarmEngine.ReconcileLibraryExternalSeeds(rctx); rerr != nil && !errors.Is(rerr, context.Canceled) {
					n.logger.Debug("periodic library seed reconcile failed", "err", rerr)
				}
				cancel()
			}
		}
	})

	go func() {
		err := eg.Wait()
		n.mu.Lock()
		n.waitErr = err
		n.mu.Unlock()
		close(waitDone)
	}()

	n.logger.Info("peerpolis node started",
		"user_id", n.identity.UserID(),
		"peer_id", n.host.PeerID().String(),
		"grpc_addr", n.grpcSrv.ListenURI(),
		"http_stream_url", n.httpStreamSrv.BaseURL(),
		"metrics_addr", n.MetricsAddr(),
		"headless_seedbox", n.headlessSeedbox,
		"port_mapping", string(n.cfg.Network.PortMapping),
		"p2p_addrs", n.host.FullAddrs(),
		"private_bt_addr", n.authTransport.DirectAddr(),
		"public_bt_addr", n.swarmEngine.PublicListenAddr(),
		"ultrapeer", n.ultrapeer.IsUltrapeer(),
		"data_dir", n.paths.DataDir,
	)
	return nil
}

// Wait blocks until all background daemon subsystems started by Start have exited.
func (n *Node) Wait() error {
	n.mu.Lock()
	waitDone := n.waitDone
	n.mu.Unlock()
	if waitDone == nil {
		return nil
	}
	<-waitDone
	n.mu.Lock()
	defer n.mu.Unlock()
	if errors.Is(n.waitErr, context.Canceled) {
		return nil
	}
	return n.waitErr
}

// Stop gracefully shuts down all daemon subsystems, drains background goroutines, stops swarms,
// and checkpoints the SQLite WAL. Stop is safe to call multiple times.
func (n *Node) Stop(ctx context.Context) error {
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
	}

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	n.stopped = true
	started := n.started
	runCancel := n.runCancel
	waitDone := n.waitDone
	n.mu.Unlock()

	if runCancel != nil {
		runCancel()
	}

	var errs []error
	if started && waitDone != nil {
		select {
		case <-waitDone:
			n.mu.Lock()
			werr := n.waitErr
			n.mu.Unlock()
			if werr != nil && !errors.Is(werr, context.Canceled) {
				errs = append(errs, werr)
			}
		case <-ctx.Done():
			errs = append(errs, fmt.Errorf("wait for daemon subsystems: %w", ctx.Err()))
		}
	}

	if err := n.closeResources(ctx); err != nil {
		errs = append(errs, err)
	}

	n.logger.Info("peerpolis node stopped")
	return errors.Join(errs...)
}

func (n *Node) closeResources(ctx context.Context) error {
	if n.networkControls != nil {
		n.networkControls.close()
	}
	var errs []error

	// Stop the remote-control console before any storage/identity teardown so
	// in-flight audio streams finish against a live library.
	if n.remoteSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		if err := n.remoteSrv.Shutdown(shutCtx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("close remote control: %w", err))
		}
		cancel()
		n.remoteSrv = nil
	}
	if n.remotePlayers != nil {
		n.remotePlayers.Close()
		n.remotePlayers = nil
	}

	// Stop the media server before any storage/identity teardown so in-flight
	// streams finish against a live library.
	if n.mediaSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		if err := n.mediaSrv.Shutdown(shutCtx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("close media server: %w", err))
		}
		cancel()
		n.mediaSrv = nil
	}

	if n.archive != nil {
		n.archive.Close()
		n.archive = nil
	}
	if n.youtube != nil {
		n.youtube.Close()
		n.youtube = nil
	}
	if n.grpcSrv != nil {
		n.grpcSrv.Stop()
		n.grpcSrv = nil
	}
	if n.metricsSrv != nil {
		if err := n.metricsSrv.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("shutdown metrics server: %w", err))
		}
		n.metricsSrv = nil
	}
	if n.httpStreamSrv != nil {
		if err := n.httpStreamSrv.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("shutdown http stream server: %w", err))
		}
		n.httpStreamSrv = nil
	}
	if n.mountWatcher != nil {
		if err := n.mountWatcher.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close mount watcher: %w", err))
		}
		n.mountWatcher = nil
	}
	if n.contractEngine != nil {
		n.contractEngine.Close()
		n.contractEngine = nil
	}
	if n.ultrapeer != nil {
		if err := n.ultrapeer.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close ultrapeer router: %w", err))
		}
		n.ultrapeer = nil
	}
	if n.reachability != nil {
		_ = n.reachability.Close()
		n.reachability = nil
	}
	if n.portMapper != nil {
		if err := n.portMapper.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close port mapping supervisor: %w", err))
		}
		n.portMapper = nil
	}
	if n.debridSource != nil {
		if err := n.debridSource.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close debrid source role: %w", err))
		}
		n.debridSource = nil
	}
	if n.swarmEngine != nil {
		// Core M44: persist accumulated reciprocal seed counters before teardown.
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if ferr := n.swarmEngine.FlushLibrarySeedCounters(flushCtx); ferr != nil && !errors.Is(ferr, context.Canceled) {
			errs = append(errs, fmt.Errorf("flush library seed counters: %w", ferr))
		}
		flushCancel()
		// SwarmEngine.Close also closes AuthTransport cleanly.
		if err := n.swarmEngine.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close swarm engine: %w", err))
		}
		n.swarmEngine = nil
		n.authTransport = nil
	} else if n.authTransport != nil {
		if err := n.authTransport.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close auth transport: %w", err))
		}
		n.authTransport = nil
	}
	if n.dedupStore != nil {
		if err := n.dedupStore.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close dedup store: %w", err))
		}
		n.dedupStore = nil
	}
	if n.identityMgr != nil {
		if err := n.identityMgr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close identity manager: %w", err))
		}
		n.identityMgr = nil
	}
	if n.sessionMgr != nil {
		if err := n.sessionMgr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close session manager: %w", err))
		}
		n.sessionMgr = nil
	}
	if n.groupMgr != nil {
		if err := n.groupMgr.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close group manager: %w", err))
		}
		n.groupMgr = nil
	}
	if n.host != nil {
		if err := n.host.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close libp2p host: %w", err))
		}
		n.host = nil
	}
	if n.db != nil {
		if err := n.db.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close sqlite db: %w", err))
		}
		n.db = nil
	}
	return errors.Join(errs...)
}

// GRPCAddr returns the canonical local gRPC dial address (unix:///... or 127.0.0.1:<port>).
func (n *Node) GRPCAddr() string {
	if n.grpcSrv == nil {
		return ""
	}
	return n.grpcSrv.ListenURI()
}

// warnMediaServerShareMountOverlap logs one warning per ShareMount that resolves
// inside the library root. Such a mount is indexed like any other library file and
// would therefore be visible on the LAN; M34 documents the gap (a real validation
// would change M19's ValidateRoot semantics) but must not stay silent about it.
func warnMediaServerShareMountOverlap(ctx context.Context, repo *storage.Repository, libraryRoot string, logger *slog.Logger) {
	if repo == nil || strings.TrimSpace(libraryRoot) == "" {
		return
	}
	realRoot, err := filepath.EvalSymlinks(libraryRoot)
	if err != nil {
		realRoot = libraryRoot
	}
	groups, err := repo.ListGroups(ctx)
	if err != nil {
		return
	}
	for _, group := range groups {
		mounts, merr := repo.ListShareMounts(ctx, group.GroupID)
		if merr != nil {
			continue
		}
		for _, mount := range mounts {
			realMount, rerr := filepath.EvalSymlinks(mount.LocalPath)
			if rerr != nil {
				realMount = mount.LocalPath
			}
			rel, rerr := filepath.Rel(realRoot, realMount)
			if rerr != nil {
				continue
			}
			if rel == "." || (!strings.HasPrefix(rel, ".."+string(filepath.Separator)) && rel != "..") {
				logger.Warn("media server: share mount resolves inside the library root and will be served on the LAN",
					"group_id", group.GroupID,
					"mount", mount.LocalPath)
			}
		}
	}
}

// MediaServerStatus returns the Core M34 media-server status and whether the
// media server is running.
func (n *Node) MediaServerStatus() (api.MediaServerStatus, bool) {
	if n.mediaSrv == nil {
		return api.MediaServerStatus{}, false
	}
	return n.mediaSrv.Status(), true
}

// MediaServerURL returns the first reachable media-server base URL (empty when
// the media server is disabled or loopback-only).
func (n *Node) MediaServerURL() string {
	if n.mediaSrv == nil {
		return ""
	}
	if urls := n.mediaSrv.LANURLs(); len(urls) > 0 {
		return urls[0]
	}
	return n.mediaSrv.BaseURL()
}

// RemoteControlStatus returns the Core M35 console status and whether the
// listener is running. The status never contains a token.
func (n *Node) RemoteControlStatus() (api.RemoteStatus, bool) {
	if n.remoteSrv == nil {
		return api.RemoteStatus{}, false
	}
	return n.remoteSrv.Status(), true
}

// RemoteControlURL returns the first LAN console URL, or the loopback URL when
// the console is not LAN-exposed.
func (n *Node) RemoteControlURL() string {
	if n.remoteSrv == nil {
		return ""
	}
	if urls := n.remoteSrv.LANURLs(); len(urls) > 0 {
		return urls[0]
	}
	scheme := "http://"
	if n.remoteSrv.Status().TLSEnabled {
		scheme = "https://"
	}
	return scheme + n.remoteSrv.Addr()
}

// StreamBaseURL returns the local HTTP Range media streaming proxy base URL.
func (n *Node) StreamBaseURL() string {
	if n.httpStreamSrv == nil {
		return ""
	}
	return n.httpStreamSrv.BaseURL()
}

// MetricsAddr returns the bound loopback Prometheus /metrics TCP address, or empty if disabled.
func (n *Node) MetricsAddr() string {
	return n.boundMetricsAddr
}

// MetricsURL returns the full loopback Prometheus /metrics URL, or empty if disabled.
func (n *Node) MetricsURL() string {
	if n.boundMetricsAddr == "" {
		return ""
	}
	return "http://" + n.boundMetricsAddr + "/metrics"
}

// HeadlessSeedbox reports whether this node is running with the headless seedbox profile enabled.
func (n *Node) HeadlessSeedbox() bool {
	return n.headlessSeedbox
}

// StremioManifestURL returns the loopback Stremio addon manifest URL when enabled, or empty otherwise.
func (n *Node) StremioManifestURL() string {
	if n.stremioBridge == nil || !n.stremioBridge.Enabled() {
		return ""
	}
	return n.stremioBridge.ManifestURL()
}

func mergeTrimmedAddrs(base, extra []string) []string {
	seen := make(map[string]struct{}, len(base)+len(extra))
	var out []string
	for _, list := range [][]string{base, extra} {
		for _, a := range list {
			trimmed := strings.TrimSpace(a)
			if trimmed == "" {
				continue
			}
			if _, dup := seen[trimmed]; dup {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

// libraryResolverOrNil returns a non-nil data.LibraryResolver only when the library exists,
// so a missing library never becomes a typed-nil interface the swarm engine would call.
func libraryResolverOrNil(svc *library.Service) data.LibraryResolver {
	if svc == nil {
		return nil
	}
	return svc
}

// fillPromotionSinkOrNil returns a non-nil fill-promotion sink only when the library exists,
// so a missing library never becomes a typed-nil interface the swarm engine would call.
func fillPromotionSinkOrNil(svc *library.Service) data.FillPromotionSink {
	if svc == nil {
		return nil
	}
	return svc
}

// fillPromotionPolicy maps the running [library] config onto the data-plane policy.
// A disabled policy returns nil so the swarm engine does not start a promotion worker.
func fillPromotionPolicy(cfg config.LibraryConfig) *data.FillPromotionPolicy {
	if !cfg.AutoPromote {
		return nil
	}
	p := fillPromotionPolicyValue(cfg)
	return &p
}

func fillPromotionPolicyValue(cfg config.LibraryConfig) data.FillPromotionPolicy {
	origins := make([]library.Origin, 0, len(cfg.AutoPromoteOrigins))
	for _, origin := range cfg.AutoPromoteOrigins {
		origins = append(origins, library.Origin(origin))
	}
	return data.FillPromotionPolicy{
		Enabled:         cfg.AutoPromote,
		Origins:         origins,
		MaxFileBytes:    cfg.AutoPromoteMaxFileBytes,
		MaxReleaseBytes: cfg.AutoPromoteMaxAlbumBytes,
		MaxTotalBytes:   cfg.AutoPromoteMaxTotalBytes,
		MinFreeBytes:    cfg.AutoPromoteMinFreeBytes,
		MinFreePercent:  cfg.AutoPromoteMinFreePercent,
		PinKind:         library.PinKind(cfg.AutoPromotePinKind),
	}
}

func (n *Node) currentLibraryPolicy() config.LibraryConfig {
	n.libraryMu.RLock()
	defer n.libraryMu.RUnlock()
	pol := n.libraryPolicy
	pol.AutoPromoteOrigins = append([]string(nil), pol.AutoPromoteOrigins...)
	return pol
}

func (n *Node) effectiveAutoCacheMaxTotalBytes() uint64 {
	n.libraryMu.RLock()
	defer n.libraryMu.RUnlock()
	return n.libraryPolicy.AutoPromoteMaxTotalBytes
}

func (n *Node) applyLibraryPolicy(cfg config.LibraryConfig) error {
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return err
	}
	n.libraryMu.Lock()
	n.libraryPolicy = cfg
	n.libraryMu.Unlock()

	n.archiveMu.Lock()
	n.archiveCfg.AutoCacheMaxTotalBytes = cfg.AutoPromoteMaxTotalBytes
	n.archiveMu.Unlock()

	if n.swarmEngine != nil {
		if err := n.swarmEngine.UpdateFillPromotionPolicy(fillPromotionPolicyValue(cfg), fillPromotionSinkOrNil(n.library)); err != nil {
			return err
		}
	}
	return nil
}

// nodeActiveStoragePath reports whether absPath is currently used by a swarm/reader. It is
// deliberately nil-safe: consolidation must never delete a pool duplicate while the swarm
// engine is absent or shutting down.
func nodeActiveStoragePath(n *Node, absPath string) bool {
	if n == nil || n.swarmEngine == nil {
		return false
	}
	clean := filepath.Clean(absPath)
	streamDirs, poolDirs, dedupRoots := n.swarmEngine.ActiveStorageSnapshot()
	for _, dir := range streamDirs {
		if storagePathWithin(clean, dir) {
			return true
		}
	}
	for _, dir := range poolDirs {
		if storagePathWithin(clean, dir) {
			return true
		}
	}
	if len(dedupRoots) > 0 {
		base := filepath.Base(clean)
		if strings.HasSuffix(base, ".blob") {
			rootHex := strings.TrimSuffix(base, ".blob")
			for _, active := range dedupRoots {
				if strings.EqualFold(active, rootHex) {
					return true
				}
			}
		}
	}
	return false
}

// storagePathWithin reports whether child is parent itself or strictly inside parent.
func storagePathWithin(child, parent string) bool {
	if strings.TrimSpace(parent) == "" || strings.TrimSpace(child) == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(parent), filepath.Clean(child))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func loadInitialBandwidthPolicy(ctx context.Context, repo *storage.Repository, cfg config.BandwidthConfig) *pbv1.BandwidthPolicy {
	if repo != nil {
		if saved, err := repo.GetBandwidthPolicy(ctx); err == nil && saved != nil {
			return saved
		}
	}
	schedules := make([]*pbv1.BandwidthWindow, 0, len(cfg.Schedules))
	for _, w := range cfg.Schedules {
		schedules = append(schedules, &pbv1.BandwidthWindow{
			DaysOfWeek:  append([]uint32(nil), w.DaysOfWeek...),
			StartMinute: w.StartMinute,
			EndMinute:   w.EndMinute,
			UseUtc:      w.UseUTC,
			UploadBps:   w.UploadBps,
			DownloadBps: w.DownloadBps,
			Label:       w.Label,
		})
	}
	return &pbv1.BandwidthPolicy{
		UploadBps:   cfg.MaxUploadBytesPerSec,
		DownloadBps: cfg.MaxDownloadBytesPerSec,
		Schedules:   schedules,
	}
}

// UserID returns the node's canonical master UserID.
func (n *Node) UserID() string {
	if n.identity == nil {
		return ""
	}
	return n.identity.UserID()
}

// DeviceID returns the node's canonical DeviceID.
func (n *Node) DeviceID() string {
	if n.identity == nil {
		return ""
	}
	return n.identity.DeviceID()
}

// PeerID returns the node's libp2p PeerID string.
func (n *Node) PeerID() string {
	if n.host == nil {
		return ""
	}
	return n.host.PeerID().String()
}

// P2PAddrs returns the node's full libp2p listen multiaddrs (/p2p/<PeerID>).
func (n *Node) P2PAddrs() []string {
	if n.host == nil {
		return nil
	}
	return n.host.FullAddrs()
}

func loadOrCreateIdentity(paths config.Paths, deviceName string, passphrase []byte, logger *slog.Logger) (*ppcrypto.Identity, error) {
	now := time.Now().UTC()
	if paths.DeviceKeyPath != "" {
		if _, err := os.Stat(paths.DeviceKeyPath); err == nil {
			id, lerr := ppcrypto.LoadPairedDeviceFiles(paths.DeviceKeyPath, paths.NodeKeyPath, paths.DeviceCertPath, passphrase, now)
			if lerr != nil {
				return nil, fmt.Errorf("load persisted paired device identity: %w", lerr)
			}
			logger.Info("loaded persisted paired device identity", "user_id", id.UserID(), "device_name", id.DeviceCertificate().GetDeviceName())
			return id, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("stat device key %q: %w", paths.DeviceKeyPath, err)
		}
	}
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

// sourceHintAddrs returns a dialable public BitTorrent listen address hint for
// source requesters. Loopback/unspecified/wildcard listeners are omitted; the
// requester then relies on DHT/trackers/PEX.
func sourceHintAddrs(addr string) []string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return nil
	}
	hostPart, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil
	}
	ip := net.ParseIP(hostPart)
	if ip == nil || ip.IsLoopback() || ip.IsUnspecified() || ip.IsPrivate() {
		return nil
	}
	return []string{net.JoinHostPort(hostPart, port)}
}

// archiveConfig returns a snapshot of the live archive configuration.
func (n *Node) archiveConfig() config.ArchiveConfig {
	n.archiveMu.RLock()
	defer n.archiveMu.RUnlock()
	return n.archiveCfg
}

func (n *Node) setArchiveConfig(cfg config.ArchiveConfig) {
	if budget := n.effectiveAutoCacheMaxTotalBytes(); budget > 0 {
		cfg.AutoCacheMaxTotalBytes = budget
	}
	n.archiveMu.Lock()
	n.archiveCfg = cfg
	n.archiveMu.Unlock()
}

func (n *Node) archiveRuntimeConfig() archive.RuntimeConfig {
	c := n.archiveConfig()
	totalBudget := n.effectiveAutoCacheMaxTotalBytes()
	if totalBudget == 0 {
		totalBudget = c.AutoCacheMaxTotalBytes
	}
	return archive.RuntimeConfig{
		Enabled: c.Enabled, DefaultTransport: c.DefaultTransport, HTTPFallback: c.HTTPFallback,
		SeedTorrentDefault: c.SeedTorrentDefault, SeedHTTPMatched: c.SeedHTTPMatched,
		MaxConcurrentJobs: c.MaxConcurrentJobs, MaxConcurrentDownloads: c.MaxConcurrentDownloads,
		MaxFileBytes: c.MaxFileBytes, MaxAlbumBytes: c.MaxAlbumBytes,
		AutoCacheEnabled: c.AutoCacheEnabled, AutoCacheMaxTotalBytes: totalBudget,
		AutoCacheMaxAlbumBytes: c.AutoCacheMaxAlbumBytes, AutoCachePromptOverBytes: c.AutoCachePromptOverBytes,
		CacheMaxBytes: c.CacheMaxBytes, CacheTTLSeconds: c.CacheTTLSeconds,
		RequestTimeoutSeconds: c.RequestTimeoutSeconds, UserAgent: c.UserAgent,
	}
}

func archiveHTTPClient(cfg config.ArchiveConfig) (*httpsource.Client, error) {
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		release := strings.TrimSuffix(version.Version, "+dev")
		ua = "PeerPolis/" + release + " (+https://github.com/peerpolis/peerpolis)"
	}
	timeout := time.Duration(cfg.RequestTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	return httpsource.New(httpsource.Config{
		UserAgent: ua, Timeout: timeout, MaxBytes: cfg.MaxFileBytes,
		Policy: httpsource.Policy{
			Mode: cfg.HTTPPolicy.Mode, Allowlist: append([]string(nil), cfg.HTTPPolicy.Allowlist...),
			Denylist:     append([]string(nil), cfg.HTTPPolicy.Denylist...),
			AllowPrivate: cfg.HTTPPolicy.AllowPrivate, AllowLoopbackHTTP: cfg.HTTPPolicy.AllowLoopback,
		},
	})
}

func (n *Node) youtubeConfig() config.YouTubeConfig {
	n.youtubeMu.RLock()
	defer n.youtubeMu.RUnlock()
	return n.youtubeCfg
}

func (n *Node) setYouTubeConfig(cfg config.YouTubeConfig) {
	n.youtubeMu.Lock()
	n.youtubeCfg = cfg
	n.youtubeMu.Unlock()
}

func youtubeHTTPClient(cfg config.YouTubeConfig) (*httpsource.Client, error) {
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		release := strings.TrimSuffix(version.Version, "+dev")
		ua = "PeerPolis/" + release + " (+https://github.com/peerpolis/peerpolis)"
	}
	maxBytes := cfg.MaxFileBytes
	if maxBytes == 0 {
		maxBytes = config.DefaultYouTubeMaxFileBytes
	}
	return httpsource.New(httpsource.Config{
		UserAgent: ua,
		Timeout:   60 * time.Second,
		MaxBytes:  maxBytes,
		Policy: httpsource.Policy{
			Mode: "allowlist",
			Allowlist: []string{
				"*.googlevideo.com",
				"*.youtube.com",
				"*.ytimg.com",
				"googlevideo.com",
				"youtube.com",
			},
		},
	})
}
