package diag

import (
	"context"
	"sort"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// NetworkTelemetryProvider supplies NAT reachability, relay, DCUtR, and DHT metrics.
type NetworkTelemetryProvider interface {
	NATTelemetry() ppnet.NATTelemetry
	DHTRoutingTableSize() int
	DHTAvgLookupMS() float64
}

// SearchTelemetryProvider supplies Ultrapeer search hit-rate metrics.
type SearchTelemetryProvider interface {
	HitRate() float64
}

// SwarmTelemetryEntry mirrors live swarm counters and computed instantaneous rates.
type SwarmTelemetryEntry struct {
	GroupID          string
	InfoHashV2Hex    string
	Visibility       pbv1.SwarmVisibility
	ClientPlane      string
	ActivePeers      uint32
	ConnectedSeeders uint32
	UploadRateBps    uint64
	DownloadRateBps  uint64
	BytesUploaded    uint64
	BytesDownloaded  uint64
	TotalBytes       uint64
	CompletedBytes   uint64
	Complete         bool
}

// DataTelemetryProvider supplies active swarm throughput and bottleneck diagnostics.
type DataTelemetryProvider interface {
	SwarmTelemetrySnapshots() []SwarmTelemetryEntry
}

// ConnectionTelemetryEntry is a read-only view of one live libp2p connection.
//
// LastActivityAt is best-effort: it is the newest of the connection open time and the
// open time of its newest still-open stream. It is not an idle heuristic and must not be
// presented as one.
type ConnectionTelemetryEntry struct {
	PeerID          string
	PeerIDShort     string
	UserID          string
	Direction       string // "inbound" | "outbound"
	Transport       string // "tcp" | "quic" | "webtransport" | "other"
	Relayed         bool
	RemoteAddr      string
	OpenedAt        int64
	LastActivityAt  int64
	Protocols       []string
	ActiveStreams   uint32
	BytesIn         uint64
	BytesOut        uint64
	RateInBps       uint64
	RateOutBps      uint64
	DiscoverySource string // "inbound"|"mdns"|"dht"|"private_pex"|"manual"|"unknown"
	Limited         bool
}

// ConnectionsTelemetryProvider supplies a bounded, point-in-time view of live libp2p connections.
type ConnectionsTelemetryProvider interface {
	ConnectionSnapshots() []ConnectionTelemetryEntry
}

// ReachabilityTelemetryProvider supplies the Milestone 16.1 port reachability
// self-test result and its bounded metrics. A nil provider means the daemon
// predates M16.1 (the capability boolean stays false).
type ReachabilityTelemetryProvider interface {
	PortReachabilityTestSnapshot() (*ppnet.ReachabilityTestResult, map[string]uint64)
	PortReachabilityMetrics() ppnet.ReachabilityMetrics
	Supported() bool
}

// TrackerTelemetryEntry is a sanitized, read-only view of one external-swarm tracker.
//
// NextAnnounceEstimate is always zero (unknown) in Milestone 17: anacrolix/torrent
// v1.63.0 exposes no announce scheduler. LastError is limited to the fixed transport
// vocabulary recorded through the public client's TrackerDialContext hook.
type TrackerTelemetryEntry struct {
	InfoHashHex          string
	TrackerID            string
	Host                 string
	Protocol             string // "http"|"https"|"udp"|"ws"|"wss"|"other"
	Tier                 uint32
	Origin               string // "metainfo"|"magnet"|"request"|"config"
	State                string // "active"|"idle"|"error"|"disabled"
	LastResultAt         int64
	LastError            string
	NextAnnounceEstimate int64
	SwarmSeeders         uint32
	SwarmPeers           uint32
	Private              bool
	Injected             bool
}

// TrackerTelemetryProvider supplies a bounded, deterministic view of trackers configured
// for external public/hybrid swarms. Private/ISOLATED swarms never appear here.
type TrackerTelemetryProvider interface {
	TrackerStatusSnapshots() []TrackerTelemetryEntry
}

// PageOptions carries GetDiagnostics request pagination. Zero limits select the defaults.
type PageOptions struct {
	ConnectionsOffset, ConnectionsLimit uint32
	TrackersOffset, TrackersLimit       uint32
}

const (
	DefaultConnectionsLimit = 50
	MaxConnectionsLimit     = 200
	DefaultTrackersLimit    = 100
	MaxTrackersLimit        = 500
)

// TrackerStateCounter is computed over the full bounded tracker set, never over a page.
type TrackerStateCounter struct {
	State string // "active"|"idle"|"error"|"disabled"
	Count uint32
}

// BandwidthTelemetryProvider supplies the active BandwidthPolicy and effective limits.
type BandwidthTelemetryProvider interface {
	Policy() *pbv1.BandwidthPolicy
}

// StorageTelemetryProvider supplies disk usage and persisted GC / audit hygiene telemetry.
type StorageTelemetryProvider interface {
	DiskUsage() (streamCacheBytes, groupPoolBytes uint64)
	GetStorageHygieneState(ctx context.Context) (storage.StorageHygieneState, error)
}

// LibraryTelemetrySnapshot combines the effective [library] auto-promotion
// policy, runtime fill-promotion/dedupe counters, and persisted library stats.
type LibraryTelemetrySnapshot struct {
	AutoPromote                     bool
	AutoPromoteOrigins              []string
	AutoPromoteMaxFileBytes         uint64
	AutoPromoteMaxAlbumBytes        uint64
	AutoPromoteMaxTotalBytes        uint64
	AutoPromoteMinFreeBytes         uint64
	AutoPromoteMinFreePercent       uint64
	AutoPromotePinKind              string
	Counters                        library.PromotionCountersSnapshot
	LibraryItems                    uint64
	LibraryBytes                    uint64
	LibraryDedupeHits               uint64
	LibraryDuplicatesPreventedBytes uint64
	LibraryAutoCachePins            uint64
	AuditAvailable                  bool
	AuditAt                         int64
	AuditOrphanFiles                uint64
	AuditOrphanBytes                uint64
	AuditReclaimedBytes             uint64
}

// LibraryTelemetryProvider supplies effective policy, runtime counters, and
// persisted library statistics for GetDiagnostics and Prometheus /metrics.
type LibraryTelemetryProvider interface {
	LibraryTelemetry(ctx context.Context) (LibraryTelemetrySnapshot, error)
}

// YouTubeTelemetrySnapshot holds privacy-safe Core M20.3 YouTube telemetry.
type YouTubeTelemetrySnapshot struct {
	Enabled              bool
	CapabilityState      string
	YtDlpVersion         string
	FFmpegAvailable      bool
	ActiveJobs           uint64
	QueuedJobs           uint64
	SearchesTotal        uint64
	SearchFailuresTotal  uint64
	DownloadsReadyTotal  uint64
	DownloadsErrorTotal  uint64
	BytesDownloaded      uint64
	RateLimitedTotal     uint64
	StreamRefreshesTotal uint64
}

// YouTubeTelemetryProvider supplies bounded Core M20.3 telemetry.
type YouTubeTelemetryProvider interface {
	YouTubeTelemetry(ctx context.Context) (YouTubeTelemetrySnapshot, error)
}

// NetworkControlsProvider supplies the Core M33 effective policy and counters.
type NetworkControlsProvider interface {
	NetworkTelemetrySnapshot() (*pbv1.NetworkPolicy, *pbv1.NetworkStatus)
}

// MediaServerTelemetrySnapshot holds the Core M34 media-server status. Every
// field is redacted-safe: no password, key, filesystem path, item id or group id.
type MediaServerTelemetrySnapshot struct {
	Enabled              bool
	Bind                 string
	LANURLs              []string
	DLNAEnabled          bool
	SubsonicEnabled      bool
	CredentialConfigured bool
	Username             string
	DisplayName          string
	ActiveStreams        uint32
	RequestsTotal        uint64
	BytesServedTotal     uint64
	AuthFailuresTotal    uint64
	SSDPPacketsTotal     uint64
}

// MediaServerTelemetryProvider supplies the Core M34 media-server status.
type MediaServerTelemetryProvider interface {
	MediaServerTelemetry() MediaServerTelemetrySnapshot
}

// RemoteControlTelemetrySnapshot holds the Core M35 remote-control status. Every
// field is redacted-safe: no token, digest, ticket, path or item id.
type RemoteControlTelemetrySnapshot struct {
	Enabled           bool
	Bind              string
	LANURLs           []string
	TLSEnabled        bool
	LANExposed        bool
	TokensActive      uint32
	TokensTotal       uint32
	RequestsTotal     uint64
	AuthFailuresTotal uint64
	RateLimitedTotal  uint64
	TicketMintsTotal  uint64
	ActiveStreams     uint32
	AuditRows         uint32
	StartedAt         int64
	// Core M38 player registry counters.
	PlayersOnline          uint32
	PlayerCommandsTotal    uint64
	PlayerCommandsRejected uint64
	PlayerCommandsExpired  uint64
	PlayerQueueDepth       uint32
}

// RemoteControlTelemetryProvider supplies the Core M35 remote-control status.
type RemoteControlTelemetryProvider interface {
	RemoteControlTelemetry() RemoteControlTelemetrySnapshot
}

// CollectorConfig wires read-only subsystem telemetry providers into Collector.
type CollectorConfig struct {
	Network         NetworkTelemetryProvider
	Search          SearchTelemetryProvider
	Data            DataTelemetryProvider
	Connections     ConnectionsTelemetryProvider
	Trackers        TrackerTelemetryProvider
	Reachability    ReachabilityTelemetryProvider
	Bandwidth       BandwidthTelemetryProvider
	Storage         StorageTelemetryProvider
	Library         LibraryTelemetryProvider
	YouTube         YouTubeTelemetryProvider
	NetworkControls NetworkControlsProvider
	MediaServer     MediaServerTelemetryProvider
	RemoteControl   RemoteControlTelemetryProvider
	DisplayMetadata SwarmDisplayMetadataProvider
	HeadlessSeedbox bool
	MetricsAddrFunc func() string
}

// DiagnosticsSnapshot represents a point-in-time node telemetry snapshot suitable for both
// gRPC GetDiagnostics responses and Prometheus /metrics exposition.
type DiagnosticsSnapshot struct {
	NATReachability     pbv1.NATReachability
	ActiveRelayAddrs    []string
	DCUtRUpgradesTotal  uint64
	DHTRoutingTableSize uint32
	DHTAvgLookupMS      float64
	UltrapeerHitRate    float64
	StreamCacheBytes    uint64
	// DebridSpillBytes (M28.1) is the allocated portion of StreamCacheBytes held by
	// Debrid per-torrent sparse spill files. It is a breakdown, not an addition.
	DebridSpillBytes         uint64
	GroupPoolBytes           uint64
	LastGCAt                 int64
	LastGCReclaimedBytes     uint64
	LastAuditAt              int64
	LastAuditCorruptedChunks uint64
	LastAuditRepairedChunks  uint64
	// Core M30.1: staging/temporary-file audit, exposed as Prometheus gauges only.
	LibraryAuditAt             int64
	LibraryAuditOrphanFiles    uint64
	LibraryAuditOrphanBytes    uint64
	LibraryAuditReclaimedBytes uint64
	ActiveSwarms               []*pbv1.SwarmBottleneckSummary
	BandwidthPolicy            *pbv1.BandwidthPolicy
	HeadlessSeedbox            bool
	MetricsAddr                string
	InternetReachability       pbv1.InternetReachability
	InternetReachable          bool
	PortMapping                *pbv1.PortMappingStatus
	NATReachabilityForced      bool
	ReachabilityTest           *ppnet.ReachabilityTestResult
	ReachabilityMetrics        ppnet.ReachabilityMetrics
	ReachabilityTestSupported  bool
	Connections                []ConnectionTelemetryEntry
	ConnectionSummary          *pbv1.ConnectionSummary // full bounded set, built pre-pagination
	Trackers                   []TrackerTelemetryEntry
	TrackerStates              []TrackerStateCounter // full bounded set
	ConnectionsTotal           uint32
	TrackersTotal              uint32
	ConnectionsLimit           uint32
	TrackersLimit              uint32
	LibraryPromotion           *LibraryTelemetrySnapshot
	YouTube                    *YouTubeTelemetrySnapshot
	// Core M33: effective network policy (redacted) and live control counters.
	NetworkPolicy *pbv1.NetworkPolicy
	NetworkStatus *pbv1.NetworkStatus
	// Core M34: media server status (nil when the media server is disabled).
	MediaServer *MediaServerTelemetrySnapshot
	// Core M35: remote-control status (nil when the console is disabled).
	RemoteControl *RemoteControlTelemetrySnapshot
}

// Collector aggregates live telemetry across network, search, data, bandwidth, and storage subsystems.
type Collector struct {
	network         NetworkTelemetryProvider
	search          SearchTelemetryProvider
	data            DataTelemetryProvider
	connections     ConnectionsTelemetryProvider
	trackers        TrackerTelemetryProvider
	reachability    ReachabilityTelemetryProvider
	bandwidth       BandwidthTelemetryProvider
	storage         StorageTelemetryProvider
	library         LibraryTelemetryProvider
	youtube         YouTubeTelemetryProvider
	networkControls NetworkControlsProvider
	mediaServer     MediaServerTelemetryProvider
	remoteControl   RemoteControlTelemetryProvider
	display         SwarmDisplayMetadataProvider
	displayCache    *displayMetadataCache
	headlessSeedbox bool
	metricsAddrFunc func() string
}

// NewCollector constructs a Collector from optional read-only subsystem providers.
func NewCollector(cfg CollectorConfig) *Collector {
	return &Collector{
		network:         cfg.Network,
		search:          cfg.Search,
		data:            cfg.Data,
		connections:     cfg.Connections,
		trackers:        cfg.Trackers,
		reachability:    cfg.Reachability,
		bandwidth:       cfg.Bandwidth,
		storage:         cfg.Storage,
		library:         cfg.Library,
		youtube:         cfg.YouTube,
		networkControls: cfg.NetworkControls,
		mediaServer:     cfg.MediaServer,
		remoteControl:   cfg.RemoteControl,
		display:         cfg.DisplayMetadata,
		displayCache:    newDisplayMetadataCache(),
		headlessSeedbox: cfg.HeadlessSeedbox,
		metricsAddrFunc: cfg.MetricsAddrFunc,
	}
}

// SetNetworkControls wires the Core M33 network-control telemetry provider after
// construction, so the gRPC server (which owns the policy rendering) can be the
// provider without an import cycle.
func (c *Collector) SetNetworkControls(provider NetworkControlsProvider) {
	if c == nil {
		return
	}
	c.networkControls = provider
}

// SetMediaServer wires the Core M34 media-server telemetry provider after
// construction, so pkg/node can attach the live listener without an import cycle.
func (c *Collector) SetMediaServer(provider MediaServerTelemetryProvider) {
	if c == nil {
		return
	}
	c.mediaServer = provider
}

// SetRemoteControl wires the Core M35 remote-control telemetry provider after
// construction, so pkg/node can attach the live listener without an import cycle.
func (c *Collector) SetRemoteControl(provider RemoteControlTelemetryProvider) {
	if c == nil {
		return
	}
	c.remoteControl = provider
}

// Snapshot collects a consistent diagnostics snapshot with default pagination.
// It is the zero-options wrapper for SnapshotPage and keeps existing callers unchanged.
func (c *Collector) Snapshot(ctx context.Context) (*DiagnosticsSnapshot, error) {
	return c.SnapshotPage(ctx, PageOptions{})
}

// SnapshotPage collects a consistent diagnostics snapshot across all configured
// subsystems and applies GetDiagnostics pagination after deterministic sorting.
func (c *Collector) SnapshotPage(ctx context.Context, opts PageOptions) (*DiagnosticsSnapshot, error) {
	snap := &DiagnosticsSnapshot{
		NATReachability: pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN,
		HeadlessSeedbox: c.headlessSeedbox,
	}
	effective := normalizePageOptions(opts)
	if c.metricsAddrFunc != nil {
		snap.MetricsAddr = c.metricsAddrFunc()
	}

	if c.network != nil {
		nat := c.network.NATTelemetry()
		snap.NATReachability = nat.Reachability
		snap.ActiveRelayAddrs = append([]string(nil), nat.ActiveRelayAddrs...)
		snap.DCUtRUpgradesTotal = nat.DCUtRUpgradesTotal
		snap.InternetReachability = ppnet.InternetReachabilityToProto(nat.InternetReachability)
		snap.InternetReachable = nat.InternetReachable
		snap.NATReachabilityForced = nat.ReachabilityForced
		snap.PortMapping = ppnet.PortMappingSnapshotToProto(nat.PortMapping)
		if sz := c.network.DHTRoutingTableSize(); sz > 0 {
			snap.DHTRoutingTableSize = uint32(sz)
		}
		snap.DHTAvgLookupMS = c.network.DHTAvgLookupMS()
	}

	if c.search != nil {
		snap.UltrapeerHitRate = c.search.HitRate()
	}

	var effUp, effDown uint64
	if c.bandwidth != nil {
		pol := c.bandwidth.Policy()
		snap.BandwidthPolicy = pol
		if pol != nil {
			effUp = pol.EffectiveUploadBps
			effDown = pol.EffectiveDownloadBps
		}
	}

	if c.storage != nil {
		snap.StreamCacheBytes, snap.GroupPoolBytes = c.storage.DiskUsage()
		// M28.1: optional breakdown so older StorageTelemetryProvider implementations
		// keep compiling while the storage GC exposes the sparse spill accounting.
		if spill, ok := c.storage.(interface{ DebridSpillBytes() uint64 }); ok {
			snap.DebridSpillBytes = spill.DebridSpillBytes()
		}
		if st, err := c.storage.GetStorageHygieneState(ctx); err == nil {
			snap.LastGCAt = st.LastGCAt
			snap.LastGCReclaimedBytes = st.LastGCReclaimedBytes
			snap.LastAuditAt = st.LastAuditAt
			snap.LastAuditCorruptedChunks = st.LastAuditCorruptedChunks
			snap.LastAuditRepairedChunks = st.LastAuditRepairedChunks
		}
		// M30.1: optional last-run staging audit stats, mirroring the DebridSpillBytes
		// pattern so older StorageTelemetryProvider implementations keep compiling.
		if stats, ok := c.storage.(interface {
			LastAuditStats() (storage.AuditStats, bool)
		}); ok {
			if last, has := stats.LastAuditStats(); has {
				snap.LibraryAuditAt = last.CompletedAt
				snap.LibraryAuditOrphanFiles = last.OrphanFiles
				snap.LibraryAuditOrphanBytes = last.OrphanBytes
			}
		}
	}

	var rawSwarms []SwarmTelemetryEntry
	if c.data != nil {
		rawSwarms = c.data.SwarmTelemetrySnapshots()
		summaries := make([]*pbv1.SwarmBottleneckSummary, 0, len(rawSwarms))
		for _, sw := range rawSwarms {
			summaries = append(summaries, &pbv1.SwarmBottleneckSummary{
				GroupId:          sw.GroupID,
				InfoHashV2Hex:    sw.InfoHashV2Hex,
				SwarmVisibility:  sw.Visibility,
				ClientPlane:      sw.ClientPlane,
				ActivePeers:      sw.ActivePeers,
				ConnectedSeeders: sw.ConnectedSeeders,
				UploadRateBps:    sw.UploadRateBps,
				DownloadRateBps:  sw.DownloadRateBps,
				BytesUploaded:    sw.BytesUploaded,
				BytesDownloaded:  sw.BytesDownloaded,
				TotalBytes:       sw.TotalBytes,
				CompletedBytes:   sw.CompletedBytes,
				Bottleneck:       classifySwarmBottleneck(sw, effUp, effDown),
			})
		}
		sort.Slice(summaries, func(i, j int) bool {
			if summaries[i].GroupId != summaries[j].GroupId {
				return summaries[i].GroupId < summaries[j].GroupId
			}
			return summaries[i].InfoHashV2Hex < summaries[j].InfoHashV2Hex
		})
		// M40: optional, best-effort display metadata for group/pool content the
		// client cannot resolve. Never fails the snapshot.
		c.attachSwarmDisplayMetadata(ctx, summaries)
		snap.ActiveSwarms = summaries
	}

	if c.connections != nil || c.data != nil {
		var fullConnections []ConnectionTelemetryEntry
		if c.connections != nil {
			fullConnections = prepareConnections(c.connections.ConnectionSnapshots())
		}
		snap.ConnectionSummary = buildConnectionSummary(fullConnections, rawSwarms)
		snap.ConnectionsTotal = uint32(len(fullConnections))
		snap.Connections = paginateConnections(fullConnections, effective.ConnectionsOffset, effective.ConnectionsLimit)
	}

	if c.trackers != nil {
		fullTrackers := prepareTrackers(c.trackers.TrackerStatusSnapshots())
		snap.TrackersTotal = uint32(len(fullTrackers))
		snap.TrackerStates = buildTrackerStateCounters(fullTrackers)
		snap.Trackers = paginateTrackers(fullTrackers, effective.TrackersOffset, effective.TrackersLimit)
	}

	if c.reachability != nil {
		snap.ReachabilityTest, _ = c.reachability.PortReachabilityTestSnapshot()
		snap.ReachabilityMetrics = c.reachability.PortReachabilityMetrics()
		snap.ReachabilityTestSupported = c.reachability.Supported()
	}

	if c.library != nil {
		if lt, err := c.library.LibraryTelemetry(ctx); err == nil {
			lt.AutoPromoteOrigins = append([]string(nil), lt.AutoPromoteOrigins...)
			sort.Strings(lt.AutoPromoteOrigins)
			lt.Counters.SkipsByReason = sortReasonCountSlice(lt.Counters.SkipsByReason)
			lt.Counters.FailuresByReason = sortReasonCountSlice(lt.Counters.FailuresByReason)
			if lt.AuditAvailable {
				snap.LibraryAuditAt = lt.AuditAt
				snap.LibraryAuditOrphanFiles = lt.AuditOrphanFiles
				snap.LibraryAuditOrphanBytes = lt.AuditOrphanBytes
				snap.LibraryAuditReclaimedBytes = lt.AuditReclaimedBytes
			}
			snap.LibraryPromotion = &lt
		}
	}
	if c.youtube != nil {
		if yt, err := c.youtube.YouTubeTelemetry(ctx); err == nil {
			snap.YouTube = &yt
		}
	}

	if c.networkControls != nil {
		snap.NetworkPolicy, snap.NetworkStatus = c.networkControls.NetworkTelemetrySnapshot()
	}
	if c.mediaServer != nil {
		ms := c.mediaServer.MediaServerTelemetry()
		snap.MediaServer = &ms
	}
	if c.remoteControl != nil {
		rc := c.remoteControl.RemoteControlTelemetry()
		snap.RemoteControl = &rc
	}

	snap.ConnectionsLimit = effective.ConnectionsLimit
	snap.TrackersLimit = effective.TrackersLimit

	return snap, nil
}

func sortReasonCountSlice(in []library.ReasonCount) []library.ReasonCount {
	if len(in) == 0 {
		return nil
	}
	out := append([]library.ReasonCount(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		return out[i].Reason < out[j].Reason
	})
	return out
}

// ToProto converts a DiagnosticsSnapshot into a GetDiagnosticsResponse protobuf.
func (s *DiagnosticsSnapshot) ToProto() *pbv1.GetDiagnosticsResponse {
	if s == nil {
		return &pbv1.GetDiagnosticsResponse{}
	}
	connections := make([]*pbv1.PeerConnectionInfo, 0, len(s.Connections))
	for _, entry := range s.Connections {
		connections = append(connections, &pbv1.PeerConnectionInfo{
			PeerId:          entry.PeerID,
			PeerIdShort:     entry.PeerIDShort,
			UserId:          entry.UserID,
			Direction:       peerConnectionDirectionToProto(entry.Direction),
			Transport:       peerTransportToProto(entry.Transport),
			Relayed:         entry.Relayed,
			RemoteAddr:      entry.RemoteAddr,
			OpenedAt:        entry.OpenedAt,
			LastActivityAt:  entry.LastActivityAt,
			Protocols:       append([]string(nil), entry.Protocols...),
			ActiveStreams:   entry.ActiveStreams,
			BytesIn:         entry.BytesIn,
			BytesOut:        entry.BytesOut,
			RateInBps:       entry.RateInBps,
			RateOutBps:      entry.RateOutBps,
			DiscoverySource: peerDiscoverySourceToProto(entry.DiscoverySource),
			Limited:         entry.Limited,
		})
	}
	trackers := make([]*pbv1.TrackerStatusInfo, 0, len(s.Trackers))
	for _, entry := range s.Trackers {
		trackers = append(trackers, &pbv1.TrackerStatusInfo{
			InfoHashHex:          entry.InfoHashHex,
			TrackerId:            entry.TrackerID,
			TrackerHost:          entry.Host,
			Protocol:             trackerProtocolToProto(entry.Protocol),
			Tier:                 entry.Tier,
			Origin:               trackerOriginToProto(entry.Origin),
			State:                trackerStateToProto(entry.State),
			LastResultAt:         entry.LastResultAt,
			LastError:            entry.LastError,
			NextAnnounceEstimate: entry.NextAnnounceEstimate,
			SwarmSeeders:         entry.SwarmSeeders,
			SwarmPeers:           entry.SwarmPeers,
			Private:              entry.Private,
			Injected:             entry.Injected,
		})
	}
	return &pbv1.GetDiagnosticsResponse{
		NatReachability:            s.NATReachability,
		ActiveRelayAddrs:           append([]string(nil), s.ActiveRelayAddrs...),
		DcutrUpgradesTotal:         s.DCUtRUpgradesTotal,
		DhtRoutingTableSize:        s.DHTRoutingTableSize,
		DhtAvgLookupMs:             s.DHTAvgLookupMS,
		UltrapeerHitRate:           s.UltrapeerHitRate,
		StreamCacheBytes:           s.StreamCacheBytes,
		GroupPoolBytes:             s.GroupPoolBytes,
		LastGcAt:                   s.LastGCAt,
		LastGcReclaimedBytes:       s.LastGCReclaimedBytes,
		LastAuditAt:                s.LastAuditAt,
		LastAuditCorruptedChunks:   s.LastAuditCorruptedChunks,
		LastAuditRepairedChunks:    s.LastAuditRepairedChunks,
		ActiveSwarms:               s.ActiveSwarms,
		BandwidthPolicy:            s.BandwidthPolicy,
		HeadlessSeedbox:            s.HeadlessSeedbox,
		MetricsAddr:                s.MetricsAddr,
		InternetReachability:       s.InternetReachability,
		InternetReachable:          s.InternetReachable,
		PortMapping:                s.PortMapping,
		NatReachabilityForced:      s.NATReachabilityForced,
		LastReachabilityTest:       ppnet.ReachabilityTestResultToProto(s.ReachabilityTest, time.Now()),
		ReachabilityTestSupported:  s.ReachabilityTestSupported,
		Connections:                connections,
		ConnectionSummary:          s.ConnectionSummary,
		Trackers:                   trackers,
		ConnectionsTotal:           s.ConnectionsTotal,
		TrackersTotal:              s.TrackersTotal,
		ConnectionsLimit:           s.ConnectionsLimit,
		TrackersLimit:              s.TrackersLimit,
		LibraryPromotion:           libraryPromotionToProto(s.LibraryPromotion),
		Youtube:                    youtubeTelemetryToProto(s.YouTube),
		LibraryAuditAt:             s.LibraryAuditAt,
		LibraryAuditOrphans:        s.LibraryAuditOrphanFiles,
		LibraryAuditReclaimedBytes: s.LibraryAuditReclaimedBytes,
		NetworkPolicy:              s.NetworkPolicy,
		NetworkStatus:              s.NetworkStatus,
		MediaServer:                mediaServerStatusToProto(s.MediaServer),
		RemoteControl:              remoteControlStatusToProto(s.RemoteControl),
	}
}

// remoteControlStatusToProto maps the Core M35 snapshot (nil-safe).
func remoteControlStatusToProto(m *RemoteControlTelemetrySnapshot) *pbv1.RemoteControlStatus {
	if m == nil {
		return nil
	}
	return &pbv1.RemoteControlStatus{
		Enabled:           m.Enabled,
		Bind:              m.Bind,
		LanUrls:           append([]string(nil), m.LANURLs...),
		TlsEnabled:        m.TLSEnabled,
		LanExposed:        m.LANExposed,
		TokensActive:      m.TokensActive,
		TokensTotal:       m.TokensTotal,
		RequestsTotal:     m.RequestsTotal,
		AuthFailuresTotal: m.AuthFailuresTotal,
		RateLimitedTotal:  m.RateLimitedTotal,
		TicketMintsTotal:  m.TicketMintsTotal,
		ActiveStreams:     m.ActiveStreams,
		AuditRows:         m.AuditRows,
		StartedAt:         m.StartedAt,
	}
}

// mediaServerStatusToProto maps the Core M34 media-server snapshot (nil-safe).
func mediaServerStatusToProto(m *MediaServerTelemetrySnapshot) *pbv1.MediaServerStatus {
	if m == nil {
		return nil
	}
	return &pbv1.MediaServerStatus{
		Enabled:              m.Enabled,
		Bind:                 m.Bind,
		LanUrls:              append([]string(nil), m.LANURLs...),
		DlnaEnabled:          m.DLNAEnabled,
		SubsonicEnabled:      m.SubsonicEnabled,
		CredentialConfigured: m.CredentialConfigured,
		Username:             m.Username,
		DisplayName:          m.DisplayName,
		ActiveStreams:        m.ActiveStreams,
		RequestsTotal:        m.RequestsTotal,
		BytesServedTotal:     m.BytesServedTotal,
	}
}

func youtubeTelemetryToProto(yt *YouTubeTelemetrySnapshot) *pbv1.YouTubeTelemetry {
	if yt == nil {
		return nil
	}
	return &pbv1.YouTubeTelemetry{
		Enabled:              yt.Enabled,
		CapabilityState:      yt.CapabilityState,
		YtDlpVersion:         yt.YtDlpVersion,
		FfmpegAvailable:      yt.FFmpegAvailable,
		ActiveJobs:           yt.ActiveJobs,
		QueuedJobs:           yt.QueuedJobs,
		SearchesTotal:        yt.SearchesTotal,
		SearchFailuresTotal:  yt.SearchFailuresTotal,
		DownloadsReadyTotal:  yt.DownloadsReadyTotal,
		DownloadsErrorTotal:  yt.DownloadsErrorTotal,
		BytesDownloaded:      yt.BytesDownloaded,
		RateLimitedTotal:     yt.RateLimitedTotal,
		StreamRefreshesTotal: yt.StreamRefreshesTotal,
	}
}

func libraryPromotionToProto(lt *LibraryTelemetrySnapshot) *pbv1.LibraryPromotionTelemetry {
	if lt == nil {
		return nil
	}
	origins := append([]string(nil), lt.AutoPromoteOrigins...)
	sort.Strings(origins)
	skips := make([]*pbv1.ReasonCount, 0, len(lt.Counters.SkipsByReason))
	for _, rc := range sortReasonCountSlice(lt.Counters.SkipsByReason) {
		skips = append(skips, &pbv1.ReasonCount{Reason: rc.Reason, Count: rc.Count})
	}
	failures := make([]*pbv1.ReasonCount, 0, len(lt.Counters.FailuresByReason))
	for _, rc := range sortReasonCountSlice(lt.Counters.FailuresByReason) {
		failures = append(failures, &pbv1.ReasonCount{Reason: rc.Reason, Count: rc.Count})
	}
	return &pbv1.LibraryPromotionTelemetry{
		AutoPromote:                     lt.AutoPromote,
		AutoPromoteOrigins:              origins,
		AutoPromoteMaxFileBytes:         lt.AutoPromoteMaxFileBytes,
		AutoPromoteMaxAlbumBytes:        lt.AutoPromoteMaxAlbumBytes,
		AutoPromoteMaxTotalBytes:        lt.AutoPromoteMaxTotalBytes,
		AutoPromoteMinFreeBytes:         lt.AutoPromoteMinFreeBytes,
		AutoPromoteMinFreePercent:       lt.AutoPromoteMinFreePercent,
		AutoPromotePinKind:              lt.AutoPromotePinKind,
		PromotedItemsTotal:              lt.Counters.PromotedItemsTotal,
		PromotedBytesTotal:              lt.Counters.PromotedBytesTotal,
		DuplicateItemsTotal:             lt.Counters.DuplicateItemsTotal,
		PreflightDedupeHitsTotal:        lt.Counters.PreflightDedupeHitsTotal,
		PreflightDedupeBytesTotal:       lt.Counters.PreflightDedupeBytesTotal,
		SkippedItemsTotal:               lt.Counters.SkippedItemsTotal,
		DeferredItemsTotal:              lt.Counters.DeferredItemsTotal,
		FailedItemsTotal:                lt.Counters.FailedItemsTotal,
		EvictionsTotal:                  lt.Counters.EvictionsTotal,
		EvictedBytesTotal:               lt.Counters.EvictedBytesTotal,
		SkipsByReason:                   skips,
		FailuresByReason:                failures,
		LibraryItems:                    lt.LibraryItems,
		LibraryBytes:                    lt.LibraryBytes,
		LibraryDedupeHits:               lt.LibraryDedupeHits,
		LibraryDuplicatesPreventedBytes: lt.LibraryDuplicatesPreventedBytes,
		LibraryAutoCachePins:            lt.LibraryAutoCachePins,
	}
}

// classifySwarmBottleneck identifies the primary throughput or availability bottleneck for a swarm.
func classifySwarmBottleneck(sw SwarmTelemetryEntry, effectiveUpBps, effectiveDownBps uint64) string {
	if !sw.Complete {
		if sw.ActivePeers == 0 {
			return "no_peers"
		}
		if sw.ConnectedSeeders == 0 && sw.DownloadRateBps == 0 {
			return "no_seeders"
		}
		if effectiveDownBps > 0 && sw.DownloadRateBps >= (effectiveDownBps*85)/100 {
			return "download_throttled"
		}
		if sw.DownloadRateBps == 0 {
			return "stalled"
		}
		return "healthy"
	}
	if effectiveUpBps > 0 && sw.UploadRateBps >= (effectiveUpBps*85)/100 {
		return "upload_throttled"
	}
	return "healthy"
}
