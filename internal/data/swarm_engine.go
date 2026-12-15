package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	torrentstorage "github.com/anacrolix/torrent/storage"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
)

// GroupContext provides the group metadata and active contract needed by SwarmEngine
// to enforce visibility locks and derive SwarmAuthToken without importing internal/control.
type GroupContext struct {
	GroupID     string
	Tier        pbv1.GroupTier
	GroupSecret []byte
	Contract    *pbv1.GroupContract
}

// GroupContextProvider resolves group tier, secret, and active contract for groupID.
type GroupContextProvider interface {
	GetGroupContext(ctx context.Context, groupID string) (*GroupContext, error)
}

// PrivatePEXPublisher announces active local swarm endpoints to a group's encrypted GossipSub topic.
type PrivatePEXPublisher func(ctx context.Context, groupID string, infoHashV2 []byte, directAddrs []string, isSeeder bool) error

// IndexRequest specifies parameters for indexing and seeding a local file or directory.
type IndexRequest struct {
	GroupID              string
	LocalPath            string
	Title                string
	SwarmVisibility      pbv1.SwarmVisibility
	GenerateHybrid       bool
	PublicTrackers       []string
	RequestProactiveSeed bool
	PieceLength          uint32
	ExcludeSubpaths      []string
	CreatedAt            int64
}

// SwarmStats summarizes live swarm telemetry for a single torrent.
type SwarmStats struct {
	GroupID          string
	InfoHashV2Hex    string
	InfoHashV1Hex    string
	Visibility       pbv1.SwarmVisibility
	ClientPlane      string // "private" or "public"
	TotalBytes       int64
	CompletedBytes   int64
	BytesUploaded    int64
	BytesDownloaded  int64
	ActivePeers      int
	ConnectedSeeders int
	IsSeeding        bool
	Complete         bool

	// Core M33 seed goals (session-scoped).
	Paused          bool
	PauseReason     string
	SeedRatio       float64
	RatioDefined    bool
	SeedingSeconds  int64
	SeedGoalRatio   float64
	SeedGoalSeconds uint64
}

// SwarmHandle represents an active download or seed managed by SwarmEngine.
type SwarmHandle interface {
	InfoHashV2() []byte
	Visibility() pbv1.SwarmVisibility
	ClientPlane() string
	Stats() SwarmStats
	WaitComplete(ctx context.Context) error
}

// SwarmEngineConfig configures the physically separated dual anacrolix/torrent clients.
type SwarmEngineConfig struct {
	Identity       *ppcrypto.Identity
	ManifestsDir   string
	FallbackDir    string
	StreamCacheDir string
	DedupStore     *DedupStore
	Auth           *AuthTransport
	Groups         GroupContextProvider
	StreamCatalog  StreamCatalogProvider
	PublishPEX     PrivatePEXPublisher
	// Library is the optional unified content library seam. When set, pool swarms whose
	// files are all held by the library are seeded in place from the canonical files
	// instead of being copied into the pool lease directory.
	Library LibraryResolver
	// FillPromotion enables automatic promotion of verified external/Debrid fills into
	// the unified library (Milestone 19.1). It is opt-in: a nil policy disables it.
	FillPromotion *FillPromotionPolicy
	// FillPromotionSink receives promoted fills. It is satisfied by *library.Service.
	FillPromotionSink FillPromotionSink
	// FillPromotionActivePath reports whether a canonical path is currently served, so
	// auto-cache eviction never unpins content under an open reader. Optional.
	FillPromotionActivePath func(absPath string) bool
	// Core M44: maximum concurrently mounted library-backed public seed torrents
	// (default 32) and counter flush interval (default 60s).
	LibrarySeedMaxActive     int
	LibrarySeedFlushInterval time.Duration
	Clock                    func() time.Time
	Logger                   *slog.Logger

	// PublicClient network knobs (NoUpload is ALWAYS false and intentionally not configurable).
	PublicListenAddr     string // e.g. ":0" or "127.0.0.1:0" in hermetic tests
	EnablePublicDHT      bool
	EnablePublicTrackers bool
	EnablePublicPEX      bool
	DisablePublicUTP     bool
	DisablePublicIPv6    bool

	// ExtraTrackers is the operator-configured fallback list for external public
	// swarms. It is applied only when an external request supplies no trackers and
	// no locally cached metainfo is available, and only when EnablePublicTrackers
	// is true. Values are validated and normalized by NewSwarmEngine; they are
	// never used for group or ISOLATED swarms.
	ExtraTrackers []string

	// Dynamic token-bucket rate limiters managed by BandwidthGovernor (non-nil allows live updates
	// without recreating SwarmEngine or dropping active swarms).
	UploadRateLimiter   *rate.Limiter
	DownloadRateLimiter *rate.Limiter

	// Milestone 11: Debrid-to-swarm ingestion. AllowLoopbackDebridHTTP permits plain http:// URLs
	// targeting 127.0.0.1/::1/localhost for hermetic httptest.NewServer verification only.
	// DebridHTTPClient is an optional test override; production uses a hardened pure-Go client.
	AllowLoopbackDebridHTTP   bool
	TransferTelemetryInterval time.Duration
	DebridHTTPClient          *http.Client

	// Core M33: bounded FIFO wait for the M28.3 per-swarm open cap. A zero
	// OpenQueueMaxWait keeps the exact M28.3 immediate-refusal contract (the
	// engine default; the daemon configures 5s).
	OpenQueueMaxWait  time.Duration
	OpenQueueMaxDepth int

	// Core M33 egress controls. All three are optional: nil keeps every
	// pre-M33 behaviour byte for byte.
	Proxy         *ppnet.Proxy
	IPFilter      *ppnet.Filter
	NetworkLimits *ppnet.Limits
	NetCounters   *ppnet.Counters
}

// SwarmThroughputSnapshot extends SwarmStats with computed instantaneous upload/download rates.
type SwarmThroughputSnapshot struct {
	SwarmStats
	UploadRateBps   uint64
	DownloadRateBps uint64
}

type swarmRateSample struct {
	at         time.Time
	uploaded   int64
	downloaded int64
}

type activeSwarm struct {
	groupID          string
	infoHashV2       infohash_v2.T
	infoHashV1       metainfo.Hash
	hasV1            bool
	visibility       pbv1.SwarmVisibility
	clientPlane      string
	isSeeder         bool
	isMount          bool
	isStreamCache    bool
	dedupHolderKey   string
	poolDestDir      string
	streamCacheDir   string
	streamReaders    int
	lastStreamAccess time.Time
	lastPEXAnnounce  time.Time
	torrent          *torrent.Torrent
	storage          interface{ Close() error }

	// engine back-reference (Core M33) so stats() can report the active goal.
	engine *SwarmEngine

	// Core M33 seed-goal state. goalMu guards only these fields; stats() and the
	// 500ms evaluation tick are the only readers/writers.
	goalMu         sync.Mutex
	paused         bool
	pauseReason    string
	seedingSince   time.Time
	seedingSeconds int64
	goalLastTick   time.Time
}

// SwarmEngine implements the Milestone 2 Dual-Client BitTorrent v2 Data Plane:
//   - privateClient: exclusively serves SWARM_VISIBILITY_ISOLATED (NoDHT, DisableTrackers,
//     DisablePEX, SwarmAuthToken + /peerpolis/bt/1.0.0 authenticated transport only).
//   - publicClient: exclusively serves SWARM_VISIBILITY_HYBRID_RECIPROCAL and
//     SWARM_VISIBILITY_PUBLIC_OPEN (standard reciprocal BitTorrent with NoUpload=false
//     permanently enforced + PrivatePEX group peer injection).
type SwarmEngine struct {
	identity       *ppcrypto.Identity
	manifestsDir   string
	streamCacheDir string
	dedupStore     *DedupStore
	auth           *AuthTransport
	groups         GroupContextProvider
	streamCatalog  StreamCatalogProvider
	library        LibraryResolver
	clock          func() time.Time
	logger         *slog.Logger

	privateClient  *torrent.Client
	publicClient   *torrent.Client
	publicBTTrace  *BTListenerTrace
	publicNoUpload bool
	extraTrackers  []string

	mu                sync.RWMutex
	publishPEX        PrivatePEXPublisher
	swarms            map[string]*activeSwarm // key: groupID + "|" + infoHashV2Hex
	pendingPeers      map[string][]PeerEndpoint
	externalSwarms    map[string]*externalSwarm          // key: canonical lowercase hex info_hash (v2 64-hex or v1 40-hex)
	externalAliases   map[string]string                  // lowercase hex alias (v1/v2/short) -> canonical externalSwarms key
	externalInspects  map[metainfo.Hash]*externalInspect // key: short infohash
	openingExternal   map[string]*externalOpenCall       // Core M43 single-flight per open key
	externalInfoCache map[metainfo.Hash]cachedExternalInfo
	// Milestone 17 tracker diagnostics: bounded, sanitized tracker status registry
	// for external public/hybrid swarms. Never populated for group/ISOLATED swarms.
	trackerStatus *trackerStatusRegistry
	// Milestone 14 lifecycle tombstones: hashes currently being torn down by
	// CloseTransfer/eviction. Open paths must not adopt or resurrect a swarm that
	// is between map detach and torrent Drop.
	externalClosing map[string]struct{}
	debridClosing   map[string]struct{}
	closed          bool

	rateMu      sync.Mutex
	rateSamples map[string]swarmRateSample

	// Milestone 11 state.
	debridSwarms   map[string]*debridSwarm
	debridInflight map[string]*debridOpenCall
	// debridMaxOpenStreams overrides debridDefaultMaxOpenStreamsPerSwarm when > 0
	// (tests and future configuration). M28.3.
	debridMaxOpenStreams    int
	openQueueMaxWait        time.Duration
	openQueueMaxDepth       int
	proxy                   *ppnet.Proxy
	ipFilter                *ppnet.Filter
	networkLimits           *ppnet.Limits
	netCounters             *ppnet.Counters
	transferBindings        map[string]*transferBinding
	transfers               *TransferTracker
	transferCloseGate       chan struct{}
	debridHTTPClient        *http.Client
	debridDownloadLimiter   *rate.Limiter
	allowLoopbackDebridHTTP bool
	telemetryInterval       time.Duration
	rootCtx                 context.Context
	rootCancel              context.CancelFunc
	debridWG                sync.WaitGroup
	sourceRetention         map[string]time.Time

	// Milestone 19.1 / 19.4: verified-fill auto-promotion, bounded promotion counters,
	// and the short-lived map that serves a loopback reader directly from canonical library
	// content when a fill was deduped.
	fillPromotion           *fillPromotionService
	fillPromotionActivePath func(absPath string) bool
	fillSink                FillPromotionSink
	promotionMetrics        *library.PromotionMetrics
	libraryHits             map[string]libraryHit // key: lowercase info_hash hex + "|" + file_index

	// Core M44: zero-copy library-backed reciprocal seeding mounts.
	librarySeedMu            sync.Mutex
	librarySeedMounts        map[string]*librarySeedMount
	librarySeedMaxActive     int
	librarySeedFlushInterval time.Duration
	librarySeedLastFlush     time.Time
	librarySeedWG            sync.WaitGroup

	// Core M33 seed goals (session-scoped; no persistence by design).
	seedGoalMu        sync.RWMutex
	seedGoal          SeedGoalPolicy
	seedGoalOverrides map[string]SeedGoalPolicy
	seedGoalHits      *atomic.Uint64
}

// NewSwarmEngine initializes both physically separated anacrolix/torrent clients using
// strictly pure-Go (Zero-CGo) storage backends.
func NewSwarmEngine(cfg SwarmEngineConfig) (*SwarmEngine, error) {
	if cfg.Identity == nil {
		return nil, errors.New("new swarm engine: identity is required")
	}
	if cfg.Auth == nil {
		return nil, errors.New("new swarm engine: auth transport is required")
	}
	if cfg.Groups == nil {
		return nil, errors.New("new swarm engine: group context provider is required")
	}
	if cfg.ManifestsDir == "" {
		return nil, errors.New("new swarm engine: manifests_dir is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	normalizedExtraTrackers, normErr := NormalizeExtraTrackers(cfg.ExtraTrackers)
	if normErr != nil {
		return nil, fmt.Errorf("new swarm engine: %w", normErr)
	}
	if !cfg.EnablePublicTrackers {
		normalizedExtraTrackers = nil
	}
	if len(cfg.ExtraTrackers) > 0 {
		httpCount, httpsCount, udpCount := trackerSchemeCounts(normalizedExtraTrackers)
		logger.Debug("external tracker fallback configured",
			"configured", len(cfg.ExtraTrackers),
			"active", len(normalizedExtraTrackers),
			"http", httpCount,
			"https", httpsCount,
			"udp", udpCount,
			"public_trackers_enabled", cfg.EnablePublicTrackers,
		)
	}

	if err := os.MkdirAll(cfg.ManifestsDir, 0o750); err != nil {
		return nil, fmt.Errorf("new swarm engine: create manifests dir: %w", err)
	}
	fallbackDir := cfg.FallbackDir
	if fallbackDir == "" {
		fallbackDir = filepath.Join(cfg.ManifestsDir, ".fallback")
	}
	if err := os.MkdirAll(fallbackDir, 0o750); err != nil {
		return nil, fmt.Errorf("new swarm engine: create fallback dir: %w", err)
	}
	streamCacheDir := cfg.StreamCacheDir
	if streamCacheDir == "" {
		streamCacheDir = filepath.Join(filepath.Dir(cfg.ManifestsDir), "stream_cache")
	}
	if err := os.MkdirAll(streamCacheDir, 0o750); err != nil {
		return nil, fmt.Errorf("new swarm engine: create stream_cache dir: %w", err)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	trackerStatus := newTrackerStatusRegistry(clock)

	// 1. privateClient: STRICT ISOLATION (SWARM_VISIBILITY_ISOLATED ONLY).
	privCfg := torrent.NewDefaultClientConfig()
	privCfg.DataDir = filepath.Join(fallbackDir, "private")
	privCfg.DefaultStorage = newFallbackClientStorage(privCfg.DataDir)
	privCfg.NoDHT = true
	privCfg.DisableTrackers = true
	privCfg.DisablePEX = true
	privCfg.LocalServiceDiscovery = nil
	privCfg.DisableTCP = true
	privCfg.DisableUTP = true
	privCfg.DisableIPv6 = true
	privCfg.DisableWebtorrent = true
	privCfg.DisableWebseeds = true
	privCfg.DialForPeerConns = false
	// Core M33: the CIDR filter applies to the private plane too. The Ranger reads
	// an atomic snapshot, so a live reload never recreates this client.
	if ranger := newIPFilterRanger(cfg.IPFilter); ranger != nil {
		privCfg.IPBlocklist = ranger
	}
	privCfg.AcceptPeerConnections = true
	privCfg.AlwaysWantConns = true
	privCfg.NoDefaultPortForwarding = true
	privCfg.DisableAcceptRateLimiting = true
	privCfg.Seed = true
	privCfg.NoUpload = false
	if cfg.UploadRateLimiter != nil {
		privCfg.UploadRateLimiter = cfg.UploadRateLimiter
	}
	if cfg.DownloadRateLimiter != nil {
		privCfg.DownloadRateLimiter = cfg.DownloadRateLimiter
	}
	privCfg.HeaderObfuscationPolicy = torrent.HeaderObfuscationPolicy{
		Preferred:        false,
		RequirePreferred: false,
	}
	privCfg.Slogger = slog.New(slog.DiscardHandler)

	privateClient, err := torrent.NewClient(privCfg)
	if err != nil {
		return nil, fmt.Errorf("new swarm engine: init privateClient: %w", err)
	}
	privateClient.AddListener(cfg.Auth)
	privateClient.AddDialer(cfg.Auth)

	// 2. publicClient: RECIPROCAL PUBLIC INTEROP (HYBRID_RECIPROCAL & PUBLIC_OPEN ONLY).
	// Public Reciprocity Invariant: NoUpload is permanently false and Seed is permanently true.
	pubCfg := torrent.NewDefaultClientConfig()
	pubCfg.DataDir = filepath.Join(fallbackDir, "public")
	pubCfg.DefaultStorage = newFallbackClientStorage(pubCfg.DataDir)
	if cfg.PublicListenAddr != "" {
		pubCfg.SetListenAddr(cfg.PublicListenAddr)
	} else {
		pubCfg.ListenPort = 0
	}
	// Milestone 16.1: the daemon owns the public BitTorrent TCP listener so the
	// reachability probe can correlate a prober's TCP connect with a real local
	// accept. The library keeps creating the UDP/uTP/DHT sockets; only its TCP
	// listener creation is suppressed and replaced by the traced listener below.
	publicTCPNetwork, publicTCPAddr := publicTCPListenAddr(cfg.PublicListenAddr, cfg.DisablePublicIPv6)
	publicTCPListener, err := net.Listen(publicTCPNetwork, publicTCPAddr)
	if err != nil {
		privateClient.Close()
		return nil, fmt.Errorf("new swarm engine: listen public BT TCP %s/%s: %w", publicTCPNetwork, publicTCPAddr, err)
	}
	publicBTTrace := NewBTListenerTrace(publicTCPListener)
	pubCfg.DisableTCP = true
	pubCfg.NoDHT = !cfg.EnablePublicDHT
	pubCfg.DisableTrackers = !cfg.EnablePublicTrackers
	pubCfg.DisablePEX = !cfg.EnablePublicPEX
	pubCfg.DisableUTP = cfg.DisablePublicUTP
	pubCfg.DisableIPv6 = cfg.DisablePublicIPv6
	pubCfg.DisableWebtorrent = true
	pubCfg.NoDefaultPortForwarding = true
	pubCfg.DisableAcceptRateLimiting = true
	pubCfg.Seed = true
	pubCfg.NoUpload = false // NON-NEGOTIABLE: Public Reciprocity Principle
	if ranger := newIPFilterRanger(cfg.IPFilter); ranger != nil {
		pubCfg.IPBlocklist = ranger
	}
	proxied := cfg.Proxy != nil && cfg.Proxy.Enabled()
	if proxied {
		// Core M33 fail-closed: transports that cannot traverse a TCP proxy are
		// disabled rather than silently leaking a direct packet.
		pubCfg.NoDHT = true
		pubCfg.DisableUTP = true
		pubCfg.DisableWebseeds = true
		pubCfg.DialForPeerConns = false // only the added proxy dialer may dial
		pubCfg.HTTPDialContext = cfg.Proxy.DialContext
		pubCfg.HTTPProxy = nil
	}
	if cfg.UploadRateLimiter != nil {
		pubCfg.UploadRateLimiter = cfg.UploadRateLimiter
	}
	if cfg.DownloadRateLimiter != nil {
		pubCfg.DownloadRateLimiter = cfg.DownloadRateLimiter
	}
	pubCfg.Slogger = slog.New(slog.DiscardHandler)
	// Milestone 17: sanitized tracker diagnostics dial hook. Installed ONLY when
	// public trackers are enabled so M0-M16 behavior is preserved when they are
	// disabled (TrackerDialContext stays nil). The wrapper returns the real dial
	// result/error unchanged and only records one sanitized observation.
	var engine *SwarmEngine
	trackerBaseDial := defaultTrackerDialContext
	if proxied {
		trackerBaseDial = cfg.Proxy.DialContext
	}
	if cfg.EnablePublicTrackers || proxied {
		pubCfg.TrackerDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if engine == nil {
				return trackerBaseDial(ctx, network, addr)
			}
			return engine.dialAndRecord(ctx, network, addr, trackerBaseDial)
		}
	}

	publicClient, err := torrent.NewClient(pubCfg)
	if err != nil {
		_ = publicBTTrace.Close()
		privateClient.Close()
		return nil, fmt.Errorf("new swarm engine: init publicClient: %w", err)
	}
	rootCtx, rootCancel := context.WithCancel(context.Background())
	telemetryInterval := cfg.TransferTelemetryInterval
	if telemetryInterval <= 0 {
		telemetryInterval = 500 * time.Millisecond
	}
	if telemetryInterval < 50*time.Millisecond {
		telemetryInterval = 50 * time.Millisecond
	}
	debridHTTPClient := cfg.DebridHTTPClient
	if debridHTTPClient == nil {
		debridHTTPClient = newDebridHTTPClient(cfg.AllowLoopbackDebridHTTP)
	}

	engine = &SwarmEngine{
		identity:                 cfg.Identity,
		manifestsDir:             cfg.ManifestsDir,
		streamCacheDir:           streamCacheDir,
		dedupStore:               cfg.DedupStore,
		auth:                     cfg.Auth,
		groups:                   cfg.Groups,
		streamCatalog:            cfg.StreamCatalog,
		library:                  cfg.Library,
		clock:                    clock,
		logger:                   logger,
		privateClient:            privateClient,
		publicClient:             publicClient,
		publicBTTrace:            publicBTTrace,
		publicNoUpload:           pubCfg.NoUpload,
		extraTrackers:            normalizedExtraTrackers,
		publishPEX:               cfg.PublishPEX,
		swarms:                   make(map[string]*activeSwarm),
		pendingPeers:             make(map[string][]PeerEndpoint),
		externalSwarms:           make(map[string]*externalSwarm),
		externalAliases:          make(map[string]string),
		externalInspects:         make(map[metainfo.Hash]*externalInspect),
		openingExternal:          make(map[string]*externalOpenCall),
		externalInfoCache:        make(map[metainfo.Hash]cachedExternalInfo),
		trackerStatus:            trackerStatus,
		externalClosing:          make(map[string]struct{}),
		debridClosing:            make(map[string]struct{}),
		rateSamples:              make(map[string]swarmRateSample),
		debridSwarms:             make(map[string]*debridSwarm),
		debridInflight:           make(map[string]*debridOpenCall),
		transferBindings:         make(map[string]*transferBinding),
		transfers:                NewTransferTracker(0, clock, logger),
		transferCloseGate:        make(chan struct{}, 1),
		debridHTTPClient:         debridHTTPClient,
		debridDownloadLimiter:    cfg.DownloadRateLimiter,
		openQueueMaxWait:         cfg.OpenQueueMaxWait,
		openQueueMaxDepth:        cfg.OpenQueueMaxDepth,
		proxy:                    cfg.Proxy,
		ipFilter:                 cfg.IPFilter,
		networkLimits:            cfg.NetworkLimits,
		netCounters:              cfg.NetCounters,
		allowLoopbackDebridHTTP:  cfg.AllowLoopbackDebridHTTP,
		telemetryInterval:        telemetryInterval,
		rootCtx:                  rootCtx,
		rootCancel:               rootCancel,
		sourceRetention:          make(map[string]time.Time),
		fillPromotionActivePath:  cfg.FillPromotionActivePath,
		fillSink:                 cfg.FillPromotionSink,
		promotionMetrics:         library.NewPromotionMetrics(),
		libraryHits:              make(map[string]libraryHit),
		librarySeedMounts:        make(map[string]*librarySeedMount),
		librarySeedMaxActive:     cfg.LibrarySeedMaxActive,
		librarySeedFlushInterval: cfg.LibrarySeedFlushInterval,
		seedGoalOverrides:        make(map[string]SeedGoalPolicy),
		seedGoalHits:             &atomic.Uint64{},
	}
	if engine.librarySeedMaxActive <= 0 {
		engine.librarySeedMaxActive = defaultLibrarySeedMaxActive
	}
	if engine.librarySeedFlushInterval <= 0 {
		engine.librarySeedFlushInterval = defaultLibrarySeedFlushInterval
	}
	engine.librarySeedLastFlush = clock()
	// Core M33: inbound public connections are gated (kill switch + CIDR filter)
	// and paced (per-peer cap) before anacrolix reads a single BitTorrent byte.
	publicBTTrace.SetGate(func(ip netip.Addr) bool {
		if engine == nil {
			return true
		}
		return engine.allowInboundPeer(ip)
	})
	publicBTTrace.SetWrap(func(conn net.Conn) net.Conn {
		if engine == nil {
			return conn
		}
		return engine.wrapInboundPeer(conn)
	})
	publicClient.AddListener(publicBTTrace)
	// Suppressing the library's TCP listener also removes the socket dialer it
	// would normally reuse for outgoing peer connections; restore TCP dialing
	// with a plain network dialer so outbound public-swarm connections (BEP 9
	// metadata, piece transfers) behave exactly as before.
	if proxied {
		// The proxy dialer is the ONLY outbound path; DialForPeerConns=false above
		// removed anacrolix's own socket dialers, so there is no direct fallback.
		publicClient.AddDialer(torrent.NetworkDialer{Network: "tcp", Dialer: dialContextFunc(func(ctx context.Context, network, addr string) (net.Conn, error) {
			return engine.dialPublicPeer(ctx, network, addr)
		})})
	} else {
		publicClient.AddDialer(torrent.NetworkDialer{Network: publicTCPNetwork, Dialer: &net.Dialer{}})
	}
	if cfg.FillPromotion != nil && cfg.FillPromotion.Enabled && cfg.FillPromotionSink != nil {
		engine.fillPromotion = newFillPromotionService(rootCtx, *cfg.FillPromotion, cfg.FillPromotionSink, logger, clock)
		engine.fillPromotion.activePath = cfg.FillPromotionActivePath
		engine.fillPromotion.metrics = engine.promotionMetrics
		engine.fillPromotion.persistMetaInfo = func(hash string, raw []byte) error {
			return engine.saveVerifiedMetaInfoAliases(hash, raw)
		}
		engine.fillPromotion.onPromoted = engine.triggerLibrarySeedReconcile
		engine.fillPromotion.start()
	}
	return engine, nil
}

// SetStreamCatalog wires or updates the StreamCatalogProvider used by OpenStream.
func (e *SwarmEngine) SetStreamCatalog(provider StreamCatalogProvider) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.streamCatalog = provider
}

// SetLibraryResolver wires or updates the unified library seam used for in-place pool
// seeding. Passing nil restores the pre-M19 copy-into-pool behavior.
func (e *SwarmEngine) SetLibraryResolver(resolver LibraryResolver) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.library = resolver
}

// libraryResolver returns the currently configured unified library seam.
func (e *SwarmEngine) libraryResolver() LibraryResolver {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.library
}

// ListActiveSwarms returns a telemetry snapshot for every currently active swarm.
func (e *SwarmEngine) ListActiveSwarms() []SwarmStats {
	e.mu.RLock()
	active := make([]*activeSwarm, 0, len(e.swarms))
	for _, as := range e.swarms {
		active = append(active, as)
	}
	e.mu.RUnlock()

	out := make([]SwarmStats, 0, len(active))
	for _, as := range active {
		out = append(out, as.stats())
	}
	return out
}

// SwarmTelemetrySnapshots returns live swarm telemetry enriched with instantaneous upload/download
// byte rates (B/s) computed since the previous sample.
func (e *SwarmEngine) SwarmTelemetrySnapshots() []SwarmThroughputSnapshot {
	swarms := e.ListActiveSwarms()
	now := e.clock()

	e.rateMu.Lock()
	defer e.rateMu.Unlock()

	liveKeys := make(map[string]struct{}, len(swarms))
	out := make([]SwarmThroughputSnapshot, 0, len(swarms))
	for _, st := range swarms {
		key := st.GroupID + "|" + st.InfoHashV2Hex
		liveKeys[key] = struct{}{}

		var upRate, downRate uint64
		if prev, ok := e.rateSamples[key]; ok {
			elapsed := now.Sub(prev.at).Seconds()
			if elapsed > 0.05 {
				if deltaUp := st.BytesUploaded - prev.uploaded; deltaUp > 0 {
					upRate = uint64(float64(deltaUp) / elapsed)
				}
				if deltaDown := st.BytesDownloaded - prev.downloaded; deltaDown > 0 {
					downRate = uint64(float64(deltaDown) / elapsed)
				}
			}
		}
		e.rateSamples[key] = swarmRateSample{
			at:         now,
			uploaded:   st.BytesUploaded,
			downloaded: st.BytesDownloaded,
		}
		out = append(out, SwarmThroughputSnapshot{
			SwarmStats:      st,
			UploadRateBps:   upRate,
			DownloadRateBps: downRate,
		})
	}
	for k := range e.rateSamples {
		if _, ok := liveKeys[k]; !ok {
			delete(e.rateSamples, k)
		}
	}
	return out
}

// ActiveStorageSnapshot returns currently active stream_cache dirs, pool dirs, and DedupStore
// pieces_root hexes so StorageGC skips every in-use path without racing SwarmEngine.
func (e *SwarmEngine) ActiveStorageSnapshot() (activeStreamDirs, activePoolDirs, activeDedupRoots []string) {
	e.mu.RLock()
	for _, as := range e.swarms {
		if as.streamCacheDir != "" {
			activeStreamDirs = append(activeStreamDirs, as.streamCacheDir)
		}
		if as.poolDestDir != "" {
			activePoolDirs = append(activePoolDirs, as.poolDestDir)
		}
	}
	for _, es := range e.externalSwarms {
		if es.streamCacheDir != "" {
			activeStreamDirs = append(activeStreamDirs, es.streamCacheDir)
		}
	}
	for _, stream := range e.debridStreamsSnapshotLocked() {
		if stream != nil && stream.cacheDir != "" {
			activeStreamDirs = append(activeStreamDirs, stream.cacheDir)
		}
	}
	e.mu.RUnlock()

	if e.dedupStore != nil {
		activeDedupRoots = e.dedupStore.ActiveRootHexes()
	}
	return activeStreamDirs, activePoolDirs, activeDedupRoots
}

func (e *SwarmEngine) debridStreamsSnapshotLocked() []*debridStream {
	if len(e.debridSwarms) == 0 {
		return nil
	}
	seen := make(map[*debridStream]struct{})
	var out []*debridStream
	for _, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		swarm.mu.RLock()
		for _, stream := range swarm.streams {
			if stream == nil {
				continue
			}
			if _, ok := seen[stream]; ok {
				continue
			}
			seen[stream] = struct{}{}
			out = append(out, stream)
		}
		swarm.mu.RUnlock()
	}
	return out
}

// RepairPoolSwarm marks corrupted pieces dirty (preserving intact pieces on disk), restarts the
// pool swarm cleanly to clear any stale mutually-complete peer connection state, re-verifies all
// pieces against BEP 52 Merkle hashes, injects healthy group peers, and waits for re-fetch completion.
// Never mutates user-owned ShareMount swarms.
func (e *SwarmEngine) RepairPoolSwarm(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	piecesRoot []byte,
	poolDestDir string,
	peers []PeerEndpoint,
) error {
	if groupID == "" || manifest == nil || len(manifest.InfoHashV2) != sha256.Size {
		return errors.New("repair pool swarm: group_id and valid manifest are required")
	}

	key := swarmKey(groupID, manifest.InfoHashV2)
	e.mu.RLock()
	existing, hasExisting := e.swarms[key]
	isMount := hasExisting && existing.isMount
	existingPoolDir := ""
	if hasExisting {
		existingPoolDir = existing.poolDestDir
	}
	e.mu.RUnlock()
	if isMount {
		return errors.New("repair pool swarm: refusing to modify read-only ShareMount swarm")
	}
	if poolDestDir == "" {
		poolDestDir = existingPoolDir
	}
	if poolDestDir == "" {
		return errors.New("repair pool swarm: pool dest dir is required")
	}

	// Drop the existing swarm handle WITHOUT deleting disk data so intact pieces remain reusable
	// while clearing any DropMutuallyCompletePeers state and stale in-memory completion caches.
	if hasExisting {
		if err := e.DropSwarm(ctx, groupID, manifest.InfoHashV2, false); err != nil {
			return fmt.Errorf("repair pool swarm: drop stale swarm: %w", err)
		}
	}

	// Clear DedupStore completedBlocks bitset for the corrupted pieces_root so anacrolix/torrent
	// re-hashes from disk and re-fetches only corrupted blocks/pieces from healthy group peers.
	if e.dedupStore != nil && len(piecesRoot) == sha256.Size {
		e.dedupStore.InvalidatePiecesRoot(piecesRoot)
	}

	handle, err := e.EnsurePoolSwarm(ctx, groupID, manifest, poolDestDir)
	if err != nil {
		return fmt.Errorf("repair pool swarm: rejoin pool swarm: %w", err)
	}

	e.mu.RLock()
	as := e.swarms[key]
	pubFn := e.publishPEX
	e.mu.RUnlock()
	if as == nil || as.torrent == nil {
		return errors.New("repair pool swarm: rejoined swarm missing active torrent")
	}

	// Inject healthy peers immediately so metadata (if not cached) and BEP 52 piece layers can be fetched.
	for _, ep := range peers {
		_ = e.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, ep)
	}
	if pubFn != nil {
		_ = pubFn(ctx, groupID, manifest.InfoHashV2, e.directAddrsForVisibility(as.visibility), false)
	}

	select {
	case <-as.torrent.GotInfo():
	case <-as.torrent.Closed():
		return errors.New("repair pool swarm: torrent closed before metadata arrived")
	case <-ctx.Done():
		return ctx.Err()
	}

	// Request all pieces and re-inject peers so BEP 52 piece-layer hashes arrive from healthy seeders
	// before calling VerifyDataContext (cached v2 metainfo saved from magnet fetches omits piece layers).
	as.torrent.DownloadAll()
	go watchV2PieceLayerHashes(as.torrent)
	for _, ep := range peers {
		_ = e.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, ep)
	}
	if pubFn != nil {
		_ = pubFn(ctx, groupID, manifest.InfoHashV2, e.directAddrsForVisibility(as.visibility), false)
	}

	if err := waitForPieceLayerHashes(ctx, as.torrent); err != nil {
		return fmt.Errorf("repair pool swarm: wait piece layer hashes: %w", err)
	}

	// Force piece re-verification directly from disk so corrupted pieces are marked incomplete
	// while intact pieces remain cached without re-downloading.
	if err := as.torrent.VerifyDataContext(ctx); err != nil {
		return fmt.Errorf("repair pool swarm: verify data: %w", err)
	}

	// Pulse priority of any incomplete pieces and re-inject healthy peers to wake request pipelines.
	as.torrent.DownloadAll()
	for i := 0; i < as.torrent.NumPieces(); i++ {
		ps := as.torrent.PieceState(i)
		if !ps.Complete {
			p := as.torrent.Piece(i)
			p.SetPriority(torrent.PiecePriorityNone)
			p.SetPriority(torrent.PiecePriorityNormal)
		}
	}
	for _, ep := range peers {
		_ = e.AddGroupPeer(ctx, groupID, manifest.InfoHashV2, ep)
	}
	if pubFn != nil {
		_ = pubFn(ctx, groupID, manifest.InfoHashV2, e.directAddrsForVisibility(as.visibility), false)
	}

	return handle.WaitComplete(ctx)
}

func waitForPieceLayerHashes(ctx context.Context, t *torrent.Torrent) error {
	if t == nil {
		return errors.New("nil torrent")
	}
	allKnown := func() bool {
		n := t.NumPieces()
		for i := 0; i < n; i++ {
			if t.PieceState(i).MissingPieceLayerHash {
				return false
			}
		}
		return true
	}
	if allKnown() {
		return nil
	}
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-t.Closed():
			return errors.New("torrent closed while awaiting BEP 52 piece layers")
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if allKnown() {
				return nil
			}
		}
	}
}

// HandleCorruptedStreamCache repairs an active stream_cache swarm in-place or evicts an idle
// corrupted cache entry so subsequent OpenStream calls fetch verified bytes cleanly.
func (e *SwarmEngine) HandleCorruptedStreamCache(
	ctx context.Context,
	groupID string,
	infoHashV2 []byte,
	localPath string,
) (bool, error) {
	if groupID == "" || len(infoHashV2) != sha256.Size {
		return false, errors.New("handle corrupted stream cache: invalid arguments")
	}
	key := swarmKey(groupID, infoHashV2)

	e.mu.RLock()
	as, ok := e.swarms[key]
	readers := 0
	isCache := false
	cacheDir := ""
	if ok {
		readers = as.streamReaders
		isCache = as.isStreamCache
		cacheDir = as.streamCacheDir
	}
	e.mu.RUnlock()

	if ok && isCache && readers > 0 && as.torrent != nil {
		if err := waitForPieceLayerHashes(ctx, as.torrent); err != nil {
			return false, err
		}
		if err := as.torrent.VerifyDataContext(ctx); err != nil {
			return false, err
		}
		return true, nil
	}

	if ok && isCache {
		if err := e.DropSwarm(ctx, groupID, infoHashV2, false); err != nil {
			return false, err
		}
		if cacheDir != "" {
			if err := os.RemoveAll(cacheDir); err != nil && !errors.Is(err, os.ErrNotExist) {
				return false, err
			}
		}
		return true, nil
	}

	if localPath != "" {
		if err := os.Remove(localPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// DedupStore returns the privateClient cross-swarm deduplication store, if configured.
func (e *SwarmEngine) DedupStore() *DedupStore {
	return e.dedupStore
}

// SetPrivatePEXPublisher wires or replaces the callback used to broadcast PrivatePEXAnnouncements.
func (e *SwarmEngine) SetPrivatePEXPublisher(fn PrivatePEXPublisher) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.publishPEX = fn
}

// PublicTCPAddr returns the bound publicClient TCP listener endpoint used by the
// Milestone 16 port-mapping supervisor. Only the TCP endpoint is exposed: the
// public BT uTP/UDP sockets are intentionally not mapped in M16 (a
// PublicBTAddrs extension is the follow-up). The address may be the IPv4
// wildcard 0.0.0.0 when public_listen_addr is ":0".
func (e *SwarmEngine) PublicTCPAddr() (netip.AddrPort, bool) {
	if e == nil || e.publicClient == nil {
		return netip.AddrPort{}, false
	}
	var fallback netip.AddrPort
	for _, a := range e.publicClient.ListenAddrs() {
		tcpAddr, ok := a.(*net.TCPAddr)
		if !ok || tcpAddr == nil || tcpAddr.Port <= 0 {
			continue
		}
		addr, ok := netip.AddrFromSlice(tcpAddr.IP)
		if !ok {
			addr = netip.IPv4Unspecified()
		}
		candidate := netip.AddrPortFrom(addr.Unmap(), uint16(tcpAddr.Port))
		if addr.Unmap().Is4() && !addr.Unmap().IsUnspecified() && !addr.Unmap().IsLoopback() {
			return candidate, true
		}
		if !fallback.IsValid() {
			fallback = candidate
		}
	}
	return fallback, fallback.IsValid()
}

// PublicBTAcceptTrace returns the public BitTorrent TCP accept trace used by
// the Milestone 16.1 reachability probe. It is nil only when the engine is nil.
func (e *SwarmEngine) PublicBTAcceptTrace() *BTListenerTrace {
	if e == nil {
		return nil
	}
	return e.publicBTTrace
}

// publicTCPListenAddr derives the daemon-owned public BT TCP listen address
// from the configured public_listen_addr. The library keeps using the same
// config for its UDP/uTP/DHT sockets; this listener replaces only its TCP
// socket so the reachability probe can observe accepts.
func publicTCPListenAddr(raw string, disableIPv6 bool) (network, addr string) {
	network = "tcp"
	if disableIPv6 {
		network = "tcp4"
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return network, ":0"
	}
	host, port, err := net.SplitHostPort(raw)
	if err != nil {
		return network, raw
	}
	return network, net.JoinHostPort(host, port)
}

// PublicListenAddr returns the bound host:port of publicClient (standard BitTorrent endpoint).
func (e *SwarmEngine) PublicListenAddr() string {
	for _, a := range e.publicClient.ListenAddrs() {
		if tcpAddr, ok := a.(*net.TCPAddr); ok {
			return tcpAddr.String()
		}
	}
	if port := e.publicClient.LocalPort(); port > 0 {
		return fmt.Sprintf("127.0.0.1:%d", port)
	}
	return ""
}

// PrivateTorrentCount returns the number of active torrents on privateClient.
func (e *SwarmEngine) PrivateTorrentCount() int {
	return len(e.privateClient.Torrents())
}

// PublicTorrentCount returns the number of active torrents on publicClient.
func (e *SwarmEngine) PublicTorrentCount() int {
	return len(e.publicClient.Torrents())
}

// PublicNoUpload reports publicClient's configured NoUpload flag.
// Per the Public Reciprocity Principle, this is permanently false.
func (e *SwarmEngine) PublicNoUpload() bool {
	return e.publicNoUpload
}

// IndexAndSeed validates swarm visibility against the group's contract, indexes localPath read-only
// into a BEP 52 (or v1+v2 hybrid) ContentManifest, persists the .torrent metainfo under ManifestsDir,
// starts seeding in-place on privateClient or publicClient, and broadcasts PrivatePEX.
func (e *SwarmEngine) IndexAndSeed(ctx context.Context, req IndexRequest) (*pbv1.ContentManifest, error) {
	if err := e.EgressAllowed(); err != nil {
		return nil, err
	}
	gctx, err := e.groups.GetGroupContext(ctx, req.GroupID)
	if err != nil {
		return nil, fmt.Errorf("index and seed group %s: %w", req.GroupID, err)
	}

	vis, err := contract.ResolveSwarmVisibility(gctx.Tier, gctx.Contract, req.SwarmVisibility)
	if err != nil {
		return nil, fmt.Errorf("index and seed group %s: %w", req.GroupID, err)
	}

	res, err := indexer.IndexPath(ctx, e.identity, indexer.IndexOptions{
		LocalPath:            req.LocalPath,
		Title:                req.Title,
		SwarmVisibility:      vis,
		GenerateHybrid:       req.GenerateHybrid && vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		PublicTrackers:       req.PublicTrackers,
		RequestProactiveSeed: req.RequestProactiveSeed,
		PieceLength:          req.PieceLength,
		ExcludeSubpaths:      req.ExcludeSubpaths,
		CreatedAt:            req.CreatedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("index and seed group %s: %w", req.GroupID, err)
	}

	if err := e.saveMetaInfoFile(res.InfoHashV2, res.MetaInfoBytes); err != nil {
		return nil, fmt.Errorf("index and seed group %s: save metainfo: %w", req.GroupID, err)
	}

	store := newReadOnlyMountStorage(res.RootPath, res.IsDirectory, res.AllowedFiles)
	spec, err := torrent.TorrentSpecFromMetaInfoErr(res.MetaInfo)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("index and seed group %s: build torrent spec: %w", req.GroupID, err)
	}
	spec.Storage = store
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = false

	client, plane := e.selectClient(vis)
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		// Strip any trackers unconditionally on privateClient.
		spec.Trackers = nil
		token := ppcrypto.DeriveSwarmAuthToken(gctx.GroupSecret, res.InfoHashV2[:])
		if err := e.auth.RegisterSwarm(req.GroupID, res.InfoHashV2[:], token); err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("index and seed group %s: register auth token: %w", req.GroupID, err)
		}
	}

	t, _, err := client.AddTorrentSpec(spec)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("index and seed group %s: add torrent: %w", req.GroupID, err)
	}

	select {
	case <-t.GotInfo():
	case <-ctx.Done():
		t.Drop()
		_ = store.Close()
		return nil, ctx.Err()
	}

	// Verify local pieces read-only so the seeder immediately advertises full bitfield.
	t.VerifyDataContext(ctx)

	// Register read-only ShareMount files with private DedupStore for cross-group ISOLATED reuse.
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && e.dedupStore != nil {
		for _, fe := range res.Manifest.Files {
			if len(fe.PiecesRoot) != sha256.Size || fe.SizeBytes == 0 {
				continue
			}
			filePath := res.RootPath
			if res.IsDirectory {
				filePath = filepath.Join(res.RootPath, filepath.FromSlash(fe.RelativePath))
			}
			_ = e.dedupStore.RegisterReadOnlySource(fe.PiecesRoot, filePath, int64(fe.SizeBytes))
		}
	}

	key := swarmKey(req.GroupID, res.InfoHashV2[:])
	as := &activeSwarm{
		engine:      e,
		groupID:     req.GroupID,
		infoHashV2:  res.InfoHashV2,
		infoHashV1:  res.InfoHashV1,
		hasV1:       res.HasV1,
		visibility:  vis,
		clientPlane: plane,
		isSeeder:    true,
		isMount:     true,
		torrent:     t,
		storage:     store,
	}

	e.mu.Lock()
	if prev, exists := e.swarms[key]; exists && prev.torrent != t {
		prev.torrent.Drop()
		if prev.storage != nil {
			_ = prev.storage.Close()
		}
	}
	e.swarms[key] = as
	pending := append([]PeerEndpoint(nil), e.pendingPeers[key]...)
	delete(e.pendingPeers, key)
	pubFn := e.publishPEX
	e.mu.Unlock()

	for _, ep := range pending {
		_ = e.injectPeerIntoSwarm(ctx, gctx, as, ep)
	}

	if pubFn != nil {
		directAddrs := e.directAddrsForVisibility(vis)
		if perr := pubFn(ctx, req.GroupID, res.InfoHashV2[:], directAddrs, true); perr != nil {
			e.logger.Debug("private pex announce after seed failed", "group_id", req.GroupID, "err", perr)
		} else {
			e.mu.Lock()
			as.lastPEXAnnounce = e.clock()
			e.mu.Unlock()
		}
	}

	e.logger.Info("seeding content manifest",
		"group_id", req.GroupID,
		"info_hash", res.InfoHashV2.HexString(),
		"visibility", vis.String(),
		"plane", plane,
		"files", len(res.Manifest.Files),
	)
	return res.Manifest, nil
}

// EnsureSwarm enforces GroupContract visibility governance, joins the appropriate client
// (privateClient for ISOLATED, publicClient for HYBRID_RECIPROCAL/PUBLIC_OPEN), and begins
// downloading and seeding into destDir.
func (e *SwarmEngine) EnsureSwarm(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	destDir string,
) (SwarmHandle, error) {
	return e.ensureSwarmInternal(ctx, groupID, manifest, destDir, false)
}

// EnsurePoolSwarm joins a collective pool or self-backup swarm. For SWARM_VISIBILITY_ISOLATED
// when DedupStore is configured, blocks are stored once by BEP 52 pieces_root across authorized
// private groups without touching publicClient. For HYBRID_RECIPROCAL / PUBLIC_OPEN, data is
// stored strictly inside destDir on publicClient.
func (e *SwarmEngine) EnsurePoolSwarm(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	destDir string,
) (SwarmHandle, error) {
	return e.ensureSwarmInternal(ctx, groupID, manifest, destDir, true)
}

func (e *SwarmEngine) ensureSwarmInternal(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	destDir string,
	usePoolDedup bool,
) (SwarmHandle, error) {
	if manifest == nil || len(manifest.InfoHashV2) != sha256.Size {
		return nil, errors.New("ensure swarm: valid manifest with 32-byte info_hash_v2 is required")
	}
	if destDir == "" {
		return nil, errors.New("ensure swarm: dest_dir is required")
	}

	gctx, err := e.groups.GetGroupContext(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("ensure swarm group %s: %w", groupID, err)
	}

	vis, err := contract.ResolveSwarmVisibility(gctx.Tier, gctx.Contract, manifest.SwarmVisibility)
	if err != nil {
		return nil, fmt.Errorf("ensure swarm group %s: %w", groupID, err)
	}

	var v2Hash infohash_v2.T
	copy(v2Hash[:], manifest.InfoHashV2)

	key := swarmKey(groupID, v2Hash[:])
	e.mu.RLock()
	if existing, ok := e.swarms[key]; ok {
		e.mu.RUnlock()
		return &swarmHandle{engine: e, swarm: existing}, nil
	}
	e.mu.RUnlock()

	var (
		store          torrentstorage.ClientImplCloser
		dedupHolderKey string
		poolDestDir    string
		libraryBacked  bool
	)
	// Milestone 19: when every file of a pool manifest already lives in the unified
	// library, seed the canonical files in place. This avoids copying the content into
	// the pool lease directory, avoids pool dedup refs, and guarantees exactly one
	// physical copy per content.
	if usePoolDedup {
		if resolver := e.libraryResolver(); resolver != nil && resolver.Root() != "" {
			seed, planErr := librarySeedPlan(ctx, manifest, resolver)
			if planErr != nil {
				return nil, fmt.Errorf("ensure pool swarm group %s: %w", groupID, planErr)
			}
			if seed.Complete {
				store = newLibraryMappedStorage(resolver.Root(), seed.Files)
				libraryBacked = true
			}
		}
	}
	if store == nil && usePoolDedup && vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && e.dedupStore != nil {
		// Strictly isolated private pool deduplication keyed by BEP 52 pieces_root.
		dedupHolderKey = "lease:" + groupID + ":" + v2Hash.HexString()
		for _, fe := range manifest.Files {
			if len(fe.PiecesRoot) == sha256.Size && fe.SizeBytes > 0 {
				if _, aerr := e.dedupStore.AcquireRef(dedupHolderKey, fe.PiecesRoot, int64(fe.SizeBytes)); aerr != nil {
					_, _ = e.dedupStore.ReleaseHolder(dedupHolderKey)
					return nil, fmt.Errorf("ensure pool swarm group %s: acquire dedup ref: %w", groupID, aerr)
				}
			}
		}
		store = e.dedupStore.ClientForSwarm(dedupHolderKey)
	} else if store == nil {
		if err := os.MkdirAll(destDir, 0o750); err != nil {
			return nil, fmt.Errorf("ensure swarm group %s: create dest dir: %w", groupID, err)
		}
		store = newDownloadStorage(destDir)
		if usePoolDedup {
			poolDestDir = filepath.Clean(destDir)
		}
	}

	var spec *torrent.TorrentSpec
	if cachedMI, ok := e.loadMetaInfoFile(v2Hash); ok {
		spec, err = torrent.TorrentSpecFromMetaInfoErr(cachedMI)
		if err != nil {
			spec = nil
		}
	}
	if spec == nil {
		spec = &torrent.TorrentSpec{
			DisplayName: manifest.Title,
			AddTorrentOpts: torrent.AddTorrentOpts{
				InfoHashV2: g.Some(v2Hash),
			},
		}
		if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && len(manifest.InfoHashV1) == 20 {
			copy(spec.InfoHash[:], manifest.InfoHashV1)
		}
		if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && len(manifest.PublicTrackers) > 0 {
			tiers := make([][]string, 0, len(manifest.PublicTrackers))
			for _, tr := range manifest.PublicTrackers {
				if tr != "" {
					tiers = append(tiers, []string{tr})
				}
			}
			spec.Trackers = tiers
		}
	}

	spec.Storage = store
	spec.DisallowDataDownload = false
	spec.DisallowDataUpload = false // Reciprocal uploading always active.

	client, plane := e.selectClient(vis)
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		spec.Trackers = nil
		token := ppcrypto.DeriveSwarmAuthToken(gctx.GroupSecret, v2Hash[:])
		if err := e.auth.RegisterSwarm(groupID, v2Hash[:], token); err != nil {
			_ = store.Close()
			if dedupHolderKey != "" {
				_, _ = e.dedupStore.ReleaseHolder(dedupHolderKey)
			}
			return nil, fmt.Errorf("ensure swarm group %s: register auth token: %w", groupID, err)
		}
	}

	t, _, err := client.AddTorrentSpec(spec)
	if err != nil {
		_ = store.Close()
		if dedupHolderKey != "" {
			_, _ = e.dedupStore.ReleaseHolder(dedupHolderKey)
		}
		return nil, fmt.Errorf("ensure swarm group %s: add torrent spec: %w", groupID, err)
	}

	var v1Hash metainfo.Hash
	hasV1 := false
	if vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && len(manifest.InfoHashV1) == 20 {
		copy(v1Hash[:], manifest.InfoHashV1)
		hasV1 = true
	}

	as := &activeSwarm{
		engine:      e,
		groupID:     groupID,
		infoHashV2:  v2Hash,
		infoHashV1:  v1Hash,
		hasV1:       hasV1,
		visibility:  vis,
		clientPlane: plane,
		isSeeder:    false,
		// A library-backed pool swarm serves read-only canonical files in place; treat it
		// like a ShareMount so repair paths never mutate the library.
		isMount:        libraryBacked,
		dedupHolderKey: dedupHolderKey,
		poolDestDir:    poolDestDir,
		torrent:        t,
		storage:        store,
	}

	e.mu.Lock()
	e.swarms[key] = as
	pending := append([]PeerEndpoint(nil), e.pendingPeers[key]...)
	delete(e.pendingPeers, key)
	pubFn := e.publishPEX
	e.mu.Unlock()

	if e.transfers != nil {
		transferID := groupTransferID(groupID, v2Hash[:])
		aliases := []string{v2Hash.HexString()}
		if hasV1 {
			aliases = append(aliases, v1Hash.HexString())
		}
		e.transfers.Register(TransferRegistration{
			TransferID:      transferID,
			GroupID:         groupID,
			InfoHash:        v2Hash.HexString(),
			InfoHashAliases: aliases,
			SourceKind:      pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
			TotalBytes:      manifest.GetTotalSizeBytes(),
		})
		if st := e.transfers.Get(transferID); st != nil && st.GetState() == pbv1.TransferState_TRANSFER_STATE_BUFFERING {
			_ = e.transfers.SetState(transferID, pbv1.TransferState_TRANSFER_STATE_DOWNLOADING, "")
		}
		e.registerTransferBinding(transferID, &transferBinding{
			transferID: transferID,
			kind:       pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP,
			groupID:    groupID,
			torrent:    t,
			active:     as,
		})
	}

	for _, ep := range pending {
		if ierr := e.injectPeerIntoSwarm(ctx, gctx, as, ep); ierr != nil {
			e.logger.Debug("inject buffered private pex peer failed", "group_id", groupID, "err", ierr)
		}
	}

	// Start downloading as soon as metadata arrives (immediately if cached, or after BEP 9 ut_metadata).
	go func() {
		select {
		case <-t.GotInfo():
			if libraryBacked {
				// Read-only library seeder: hash the canonical files so the torrent
				// advertises a complete bitfield; never request or write pieces. Mark the
				// swarm as a seeder only after verification so the pre-metadata dial path
				// can still fetch the BEP 9 info dictionary from a publisher peer.
				t.VerifyDataContext(ctx)
				if t.BytesMissing() == 0 && t.BytesCompleted() == t.Length() {
					e.mu.Lock()
					as.isSeeder = true
					announceFn := e.publishPEX
					e.mu.Unlock()
					if announceFn != nil {
						_ = announceFn(context.Background(), groupID, v2Hash[:], e.directAddrsForVisibility(vis), true)
					}
				}
				return
			}
			t.DownloadAll()
			// Cache raw .torrent metainfo locally once received.
			mi := t.Metainfo()
			var buf bytes.Buffer
			if err := mi.Write(&buf); err == nil {
				_ = e.saveMetaInfoFile(v2Hash, buf.Bytes())
			}
			// If already 100% complete (e.g. instant DedupStore hit), immediately announce as seeder.
			if t.BytesMissing() == 0 && t.BytesCompleted() == t.Length() {
				e.mu.RLock()
				announceFn := e.publishPEX
				e.mu.RUnlock()
				if announceFn != nil {
					_ = announceFn(context.Background(), groupID, v2Hash[:], e.directAddrsForVisibility(vis), true)
				}
				return
			}
			watchV2PieceLayerHashes(t)
		case <-t.Closed():
		}
	}()

	if pubFn != nil {
		directAddrs := e.directAddrsForVisibility(vis)
		if perr := pubFn(ctx, groupID, v2Hash[:], directAddrs, false); perr != nil {
			e.logger.Debug("private pex announce on ensure swarm failed", "group_id", groupID, "err", perr)
		}
	}

	return &swarmHandle{engine: e, swarm: as}, nil
}

// AddGroupPeer injects a PrivatePEX-discovered group peer into an active swarm (or buffers it
// until EnsureSwarm joins the swarm).
func (e *SwarmEngine) AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, ep PeerEndpoint) error {
	if groupID == "" || len(infoHashV2) != sha256.Size {
		return errors.New("add group peer: group_id and 32-byte info_hash_v2 are required")
	}

	key := swarmKey(groupID, infoHashV2)
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return errors.New("add group peer: swarm engine closed")
	}
	as, ok := e.swarms[key]
	if !ok {
		e.pendingPeers[key] = appendUniqueEndpoint(e.pendingPeers[key], ep)
		e.mu.Unlock()
		return nil
	}
	e.mu.Unlock()

	gctx, err := e.groups.GetGroupContext(ctx, groupID)
	if err != nil {
		return fmt.Errorf("add group peer %s: %w", groupID, err)
	}
	return e.injectPeerIntoSwarm(ctx, gctx, as, ep)
}

func (e *SwarmEngine) injectPeerIntoSwarm(ctx context.Context, gctx *GroupContext, as *activeSwarm, ep PeerEndpoint) error {
	// Completed seeders passively accept inbound connections and never dial outbound peers:
	// dialing outbound from a seeder while a leecher simultaneously dials the seeder can trigger
	// duplicate-PeerID connection drops on isolated AuthTransport virtual loopback routes.
	// If a leecher announces itself to an already-seeding peer, respond with a debounced
	// PrivatePEX seeder announcement so late-joining leechers initiate a single-direction dial.
	localComplete := as.isSeeder || (as.torrent.Info() != nil && as.torrent.BytesMissing() == 0 && as.torrent.BytesCompleted() == as.torrent.Length())
	if localComplete {
		if !ep.IsSeeder {
			e.maybeAnnounceSeederPEX(ctx, as)
		}
		return nil
	}

	if as.visibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		token := ppcrypto.DeriveSwarmAuthToken(gctx.GroupSecret, as.infoHashV2[:])
		vaddr, err := e.auth.RegisterPeerRoute(as.groupID, as.infoHashV2[:], token, ep)
		if err != nil {
			return err
		}
		as.torrent.AddPeers([]torrent.PeerInfo{{
			Addr:    vaddr,
			Source:  torrent.PeerSourceDirect,
			Trusted: true,
		}})
		return nil
	}

	// HYBRID_RECIPROCAL / PUBLIC_OPEN: inject group peer's standard publicClient TCP endpoints.
	var peers []torrent.PeerInfo
	for _, addrStr := range ep.DirectAddrs {
		tcpAddr, err := net.ResolveTCPAddr("tcp", addrStr)
		if err != nil {
			continue
		}
		peers = append(peers, torrent.PeerInfo{
			Addr:    tcpAddr,
			Source:  torrent.PeerSourceDirect,
			Trusted: true,
		})
	}
	if len(peers) > 0 {
		as.torrent.AddPeers(peers)
	}
	return nil
}

const seederPEXReplyCooldown = 2 * time.Second

func (e *SwarmEngine) maybeAnnounceSeederPEX(ctx context.Context, as *activeSwarm) {
	now := e.clock()
	e.mu.Lock()
	if e.closed || e.publishPEX == nil {
		e.mu.Unlock()
		return
	}
	if !as.lastPEXAnnounce.IsZero() && now.Sub(as.lastPEXAnnounce) < seederPEXReplyCooldown {
		e.mu.Unlock()
		return
	}
	as.lastPEXAnnounce = now
	pubFn := e.publishPEX
	e.mu.Unlock()

	if err := pubFn(ctx, as.groupID, as.infoHashV2[:], e.directAddrsForVisibility(as.visibility), true); err != nil {
		e.logger.Debug("private pex seeder reply announce failed", "group_id", as.groupID, "err", err)
	}
}

// DropSwarm stops seeding/downloading for (groupID, infoHashV2), unregisters its SwarmAuthToken,
// and when deleteData is true safely releases DedupStore refs or deletes pool data (never touching ShareMounts).
func (e *SwarmEngine) DropSwarm(_ context.Context, groupID string, infoHashV2 []byte, deleteData bool) error {
	key := swarmKey(groupID, infoHashV2)
	e.mu.Lock()
	as, ok := e.swarms[key]
	if ok {
		delete(e.swarms, key)
	}
	delete(e.pendingPeers, key)
	e.mu.Unlock()

	e.completeGroupTransfer(groupID, infoHashV2)
	// Milestone 17: drop any (defensive) tracker diagnostics for this info hash.
	if len(infoHashV2) > 0 {
		e.trackerStatus.evictInfoHash(hex.EncodeToString(infoHashV2))
	}
	if !ok {
		if deleteData && e.dedupStore != nil && len(infoHashV2) == sha256.Size {
			holderKey := "lease:" + groupID + ":" + hex.EncodeToString(infoHashV2)
			_, err := e.dedupStore.ReleaseHolder(holderKey)
			return err
		}
		return nil
	}
	if as.visibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		e.auth.UnregisterSwarm(groupID, infoHashV2)
	}
	as.torrent.Drop()

	var errs []error
	if as.storage != nil {
		if err := as.storage.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if deleteData && !as.isMount {
		if as.dedupHolderKey != "" && e.dedupStore != nil {
			if _, err := e.dedupStore.ReleaseHolder(as.dedupHolderKey); err != nil {
				errs = append(errs, err)
			}
		} else if as.poolDestDir != "" {
			if err := os.RemoveAll(as.poolDestDir); err != nil && !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// SwarmHealth returns live telemetry for an active swarm.
func (e *SwarmEngine) SwarmHealth(_ context.Context, groupID string, infoHashV2 []byte) (SwarmStats, error) {
	key := swarmKey(groupID, infoHashV2)
	e.mu.RLock()
	as, ok := e.swarms[key]
	e.mu.RUnlock()
	if !ok {
		return SwarmStats{}, fmt.Errorf("swarm health: swarm %s/%s not active", groupID, hex.EncodeToString(infoHashV2))
	}
	return as.stats(), nil
}

// watchV2PieceLayerHashes works around an anacrolix/torrent v1.63.0 BEP 52 magnet wake-up gap:
// when a v2 torrent is joined by info_hash_v2 without cached piece layers and storage already
// reports Completion{Complete: false, Ok: true} (such as DedupStore), Piece.setV2Hash updates
// pieceRequestOrder once BEP 52 Hashes arrive without calling onNeedUpdateRequests on peers.
// Pulsing each newly-hashed piece's priority wakes connected peers immediately.
func watchV2PieceLayerHashes(t *torrent.Torrent) {
	if t == nil {
		return
	}
	numPieces := t.NumPieces()
	if numPieces <= 0 {
		return
	}

	// If piece-layer hashes already arrived between GotInfo() and this watcher starting while
	// no data bytes have been read yet, pulse all ready wanted pieces once so peers wake up.
	ts := t.Stats()
	noDataYet := ts.BytesReadData.Int64() == 0
	missing := make([]bool, numPieces)
	missingCount := 0
	for i := 0; i < numPieces; i++ {
		ps := t.PieceState(i)
		if ps.MissingPieceLayerHash {
			missing[i] = true
			missingCount++
		} else if noDataYet && !ps.Complete && ps.Priority != torrent.PiecePriorityNone {
			p := t.Piece(i)
			p.SetPriority(torrent.PiecePriorityNone)
			p.SetPriority(ps.Priority)
		}
	}
	if missingCount == 0 {
		return
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for missingCount > 0 {
		select {
		case <-t.Closed():
			return
		case <-ticker.C:
		}
		for i := 0; i < numPieces; i++ {
			if !missing[i] {
				continue
			}
			ps := t.PieceState(i)
			if ps.MissingPieceLayerHash {
				continue
			}
			missing[i] = false
			missingCount--
			if !ps.Complete && ps.Priority != torrent.PiecePriorityNone {
				p := t.Piece(i)
				p.SetPriority(torrent.PiecePriorityNone)
				p.SetPriority(ps.Priority)
			}
		}
	}
}

// GetMetaInfoBytes reads the cached BEP 52 / hybrid .torrent file for infoHashV2 from ManifestsDir.
func (e *SwarmEngine) GetMetaInfoBytes(infoHashV2 []byte) ([]byte, error) {
	if len(infoHashV2) != sha256.Size {
		return nil, errors.New("get metainfo bytes: invalid info_hash_v2 length")
	}
	path := filepath.Join(e.manifestsDir, hex.EncodeToString(infoHashV2)+".torrent")
	return os.ReadFile(path)
}

// Close shuts down both privateClient and publicClient cleanly, followed by AuthTransport.
func (e *SwarmEngine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	active := make([]*activeSwarm, 0, len(e.swarms))
	for _, as := range e.swarms {
		active = append(active, as)
	}
	extActive := make([]*externalSwarm, 0, len(e.externalSwarms))
	for _, es := range e.externalSwarms {
		extActive = append(extActive, es)
	}
	extInspects := make([]*externalInspect, 0, len(e.externalInspects))
	for _, ins := range e.externalInspects {
		extInspects = append(extInspects, ins)
	}
	debridSwarms := make([]*debridSwarm, 0, len(e.debridSwarms))
	seenDebrid := make(map[*debridSwarm]struct{})
	for _, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if _, ok := seenDebrid[swarm]; ok {
			continue
		}
		seenDebrid[swarm] = struct{}{}
		debridSwarms = append(debridSwarms, swarm)
	}
	e.swarms = make(map[string]*activeSwarm)
	e.pendingPeers = make(map[string][]PeerEndpoint)
	e.externalSwarms = make(map[string]*externalSwarm)
	e.externalAliases = make(map[string]string)
	e.externalInspects = make(map[metainfo.Hash]*externalInspect)
	e.openingExternal = make(map[string]*externalOpenCall)
	e.externalInfoCache = make(map[metainfo.Hash]cachedExternalInfo)
	e.externalClosing = make(map[string]struct{})
	e.debridClosing = make(map[string]struct{})
	e.debridSwarms = make(map[string]*debridSwarm)
	e.debridInflight = make(map[string]*debridOpenCall)
	e.transferBindings = make(map[string]*transferBinding)
	e.mu.Unlock()

	// Core M44: persist session seed counters and drop library-backed seed
	// torrents while the library database is still open.
	e.closeLibrarySeeds(context.Background())
	e.librarySeedWG.Wait()

	if e.rootCancel != nil {
		e.rootCancel()
	}
	if e.fillPromotion != nil {
		e.fillPromotion.close()
	}
	e.debridWG.Wait()

	// Core M33: no queued caller may outlive the engine.
	for _, swarm := range debridSwarms {
		swarm.mu.Lock()
		swarm.failWaitersLocked()
		swarm.mu.Unlock()
	}

	// Milestone 19.2: capture any unpromoted verified external/Debrid fills before
	// closing torrents and storage handles, then flush deferred cross-FS copies once
	// all open OS handles are released.
	type extShutdownPromo struct {
		es    *externalSwarm
		tasks []externalPromotionTask
	}
	type debridShutdownPromo struct {
		stream *debridStream
		cand   FillPromotionCandidate
	}
	var extPromos []extShutdownPromo
	var debridPromos []debridShutdownPromo
	if e.PromotionEnabled() {
		for _, es := range extActive {
			if tasks := e.externalCompletedCandidates(es); len(tasks) > 0 {
				extPromos = append(extPromos, extShutdownPromo{es: es, tasks: tasks})
			}
		}
		for _, swarm := range debridSwarms {
			swarm.mu.Lock()
			streams := make([]*debridStream, 0, len(swarm.streams))
			for _, st := range swarm.streams {
				if st != nil {
					streams = append(streams, st)
				}
			}
			swarm.mu.Unlock()
			for _, st := range streams {
				if cand, ok := e.prepareDebridTeardownPromotion(context.Background(), st); ok {
					debridPromos = append(debridPromos, debridShutdownPromo{stream: st, cand: cand})
				}
			}
		}
	}

	for _, as := range active {
		as.torrent.Drop()
	}
	for _, es := range extActive {
		if es.ownsTorrent && es.torrent != nil {
			es.torrent.Drop()
		}
	}
	for _, ins := range extInspects {
		if ins.torrent != nil {
			ins.torrent.Drop()
		}
	}
	for _, swarm := range debridSwarms {
		swarm.mu.Lock()
		t := swarm.torrent
		storage := swarm.storage
		for _, stream := range swarm.streams {
			if stream != nil {
				stream.close()
				if stream.cache != nil {
					_ = stream.cache.CloseFile()
				}
			}
		}
		swarm.mu.Unlock()
		if t != nil {
			t.Drop()
		}
		if storage != nil {
			_ = storage.Close()
		}
	}

	var errs []error
	e.privateClient.Close()
	if e.publicBTTrace != nil {
		_ = e.publicBTTrace.Close()
	}
	e.publicClient.Close()
	for _, as := range active {
		if as.storage != nil {
			if err := as.storage.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, es := range extActive {
		if es.ownsTorrent && es.storage != nil {
			if err := es.storage.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if len(extPromos) > 0 || len(debridPromos) > 0 {
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 15*time.Second)
		for _, item := range extPromos {
			if flushCtx.Err() != nil {
				break
			}
			e.promoteExternalCandidatesDeferred(flushCtx, item.es, item.tasks)
		}
		for _, item := range debridPromos {
			if flushCtx.Err() != nil {
				break
			}
			e.runDebridTeardownPromotion(item.stream, item.cand)
		}
		flushCancel()
	}
	if err := e.auth.Close(); err != nil {
		errs = append(errs, err)
	}
	if e.transfers != nil {
		e.transfers.Close()
	}
	return errors.Join(errs...)
}

func (e *SwarmEngine) selectClient(vis pbv1.SwarmVisibility) (*torrent.Client, string) {
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		return e.privateClient, "private"
	}
	return e.publicClient, "public"
}

func (e *SwarmEngine) directAddrsForVisibility(vis pbv1.SwarmVisibility) []string {
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
		return e.auth.DirectAddrs()
	}
	if pubAddr := e.PublicListenAddr(); pubAddr != "" {
		return []string{pubAddr}
	}
	return nil
}

func (e *SwarmEngine) saveMetaInfoFile(v2Hash infohash_v2.T, raw []byte) error {
	target := filepath.Join(e.manifestsDir, v2Hash.HexString()+".torrent")
	tmp, err := os.CreateTemp(e.manifestsDir, ".metainfo-*.tmp")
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
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (e *SwarmEngine) loadMetaInfoFile(v2Hash infohash_v2.T) (*metainfo.MetaInfo, bool) {
	target := filepath.Join(e.manifestsDir, v2Hash.HexString()+".torrent")
	mi, err := metainfo.LoadFromFile(target)
	if err != nil {
		return nil, false
	}
	return mi, true
}

func appendUniqueEndpoint(list []PeerEndpoint, ep PeerEndpoint) []PeerEndpoint {
	for i := range list {
		if ep.Libp2pPeerID != "" && list[i].Libp2pPeerID == ep.Libp2pPeerID {
			list[i] = ep
			return list
		}
	}
	return append(list, ep)
}

func (as *activeSwarm) stats() SwarmStats {
	ts := as.torrent.Stats()
	var totalBytes, completedBytes int64
	complete := false
	if as.torrent.Info() != nil {
		totalBytes = as.torrent.Length()
		completedBytes = as.torrent.BytesCompleted()
		complete = completedBytes == totalBytes && as.torrent.BytesMissing() == 0
	}
	var v1Hex string
	if as.hasV1 {
		v1Hex = as.infoHashV1.HexString()
	}
	paused, pauseReason, seedingSeconds := as.seedGoalState()
	ratio, ratioDefined := seedRatio(ts.BytesWrittenData.Int64(), ts.BytesReadData.Int64())
	goal := SeedGoalPolicy{}
	if as.engine != nil {
		goal = as.engine.swarmSeedGoal(as)
	}
	return SwarmStats{
		GroupID:          as.groupID,
		InfoHashV2Hex:    as.infoHashV2.HexString(),
		InfoHashV1Hex:    v1Hex,
		Visibility:       as.visibility,
		ClientPlane:      as.clientPlane,
		TotalBytes:       totalBytes,
		CompletedBytes:   completedBytes,
		BytesUploaded:    ts.BytesWrittenData.Int64(),
		BytesDownloaded:  ts.BytesReadData.Int64(),
		ActivePeers:      ts.ActivePeers,
		ConnectedSeeders: ts.ConnectedSeeders,
		// A paused swarm is not seeding: report it truthfully rather than claiming
		// to seed while upload is disabled.
		IsSeeding:       (as.isSeeder || complete) && !paused,
		Complete:        complete,
		Paused:          paused,
		PauseReason:     pauseReason,
		SeedRatio:       ratio,
		RatioDefined:    ratioDefined,
		SeedingSeconds:  seedingSeconds,
		SeedGoalRatio:   goal.Ratio,
		SeedGoalSeconds: goal.TimeSeconds,
	}
}

type swarmHandle struct {
	engine *SwarmEngine
	swarm  *activeSwarm
}

func (h *swarmHandle) InfoHashV2() []byte {
	return append([]byte(nil), h.swarm.infoHashV2[:]...)
}

func (h *swarmHandle) Visibility() pbv1.SwarmVisibility {
	return h.swarm.visibility
}

func (h *swarmHandle) ClientPlane() string {
	return h.swarm.clientPlane
}

func (h *swarmHandle) Stats() SwarmStats {
	return h.swarm.stats()
}

func (h *swarmHandle) WaitComplete(ctx context.Context) error {
	select {
	case <-h.swarm.torrent.GotInfo():
	case <-h.swarm.torrent.Closed():
		return errors.New("wait complete: torrent closed before receiving metadata")
	case <-ctx.Done():
		return ctx.Err()
	}

	h.swarm.torrent.DownloadAll()

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	for {
		if h.swarm.torrent.BytesMissing() == 0 && h.swarm.torrent.BytesCompleted() == h.swarm.torrent.Length() {
			// Broadcast seeder PrivatePEX upon completing download so peers know we now seed.
			h.engine.mu.RLock()
			pubFn := h.engine.publishPEX
			h.engine.mu.RUnlock()
			if pubFn != nil {
				_ = pubFn(ctx, h.swarm.groupID, h.swarm.infoHashV2[:], h.engine.directAddrsForVisibility(h.swarm.visibility), true)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-h.swarm.torrent.Closed():
			return errors.New("wait complete: torrent closed before completion")
		case <-ticker.C:
		}
	}
}
