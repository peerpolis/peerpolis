package diag

import (
	"context"
	"sort"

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

// BandwidthTelemetryProvider supplies the active BandwidthPolicy and effective limits.
type BandwidthTelemetryProvider interface {
	Policy() *pbv1.BandwidthPolicy
}

// StorageTelemetryProvider supplies disk usage and persisted GC / audit hygiene telemetry.
type StorageTelemetryProvider interface {
	DiskUsage() (streamCacheBytes, groupPoolBytes uint64)
	GetStorageHygieneState(ctx context.Context) (storage.StorageHygieneState, error)
}

// CollectorConfig wires read-only subsystem telemetry providers into Collector.
type CollectorConfig struct {
	Network         NetworkTelemetryProvider
	Search          SearchTelemetryProvider
	Data            DataTelemetryProvider
	Bandwidth       BandwidthTelemetryProvider
	Storage         StorageTelemetryProvider
	HeadlessSeedbox bool
	MetricsAddrFunc func() string
}

// DiagnosticsSnapshot represents a point-in-time node telemetry snapshot suitable for both
// gRPC GetDiagnostics responses and Prometheus /metrics exposition.
type DiagnosticsSnapshot struct {
	NATReachability          pbv1.NATReachability
	ActiveRelayAddrs         []string
	DCUtRUpgradesTotal       uint64
	DHTRoutingTableSize      uint32
	DHTAvgLookupMS           float64
	UltrapeerHitRate         float64
	StreamCacheBytes         uint64
	GroupPoolBytes           uint64
	LastGCAt                 int64
	LastGCReclaimedBytes     uint64
	LastAuditAt              int64
	LastAuditCorruptedChunks uint64
	LastAuditRepairedChunks  uint64
	ActiveSwarms             []*pbv1.SwarmBottleneckSummary
	BandwidthPolicy          *pbv1.BandwidthPolicy
	HeadlessSeedbox          bool
	MetricsAddr              string
	InternetReachability     pbv1.InternetReachability
	InternetReachable        bool
	PortMapping              *pbv1.PortMappingStatus
	NATReachabilityForced    bool
}

// Collector aggregates live telemetry across network, search, data, bandwidth, and storage subsystems.
type Collector struct {
	network         NetworkTelemetryProvider
	search          SearchTelemetryProvider
	data            DataTelemetryProvider
	bandwidth       BandwidthTelemetryProvider
	storage         StorageTelemetryProvider
	headlessSeedbox bool
	metricsAddrFunc func() string
}

// NewCollector constructs a Collector from optional read-only subsystem providers.
func NewCollector(cfg CollectorConfig) *Collector {
	return &Collector{
		network:         cfg.Network,
		search:          cfg.Search,
		data:            cfg.Data,
		bandwidth:       cfg.Bandwidth,
		storage:         cfg.Storage,
		headlessSeedbox: cfg.HeadlessSeedbox,
		metricsAddrFunc: cfg.MetricsAddrFunc,
	}
}

// Snapshot collects a consistent diagnostics snapshot across all configured subsystems.
func (c *Collector) Snapshot(ctx context.Context) (*DiagnosticsSnapshot, error) {
	snap := &DiagnosticsSnapshot{
		NATReachability: pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN,
		HeadlessSeedbox: c.headlessSeedbox,
	}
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
		if st, err := c.storage.GetStorageHygieneState(ctx); err == nil {
			snap.LastGCAt = st.LastGCAt
			snap.LastGCReclaimedBytes = st.LastGCReclaimedBytes
			snap.LastAuditAt = st.LastAuditAt
			snap.LastAuditCorruptedChunks = st.LastAuditCorruptedChunks
			snap.LastAuditRepairedChunks = st.LastAuditRepairedChunks
		}
	}

	if c.data != nil {
		rawSwarms := c.data.SwarmTelemetrySnapshots()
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
		snap.ActiveSwarms = summaries
	}

	return snap, nil
}

// ToProto converts a DiagnosticsSnapshot into a GetDiagnosticsResponse protobuf.
func (s *DiagnosticsSnapshot) ToProto() *pbv1.GetDiagnosticsResponse {
	if s == nil {
		return &pbv1.GetDiagnosticsResponse{}
	}
	return &pbv1.GetDiagnosticsResponse{
		NatReachability:          s.NATReachability,
		ActiveRelayAddrs:         append([]string(nil), s.ActiveRelayAddrs...),
		DcutrUpgradesTotal:       s.DCUtRUpgradesTotal,
		DhtRoutingTableSize:      s.DHTRoutingTableSize,
		DhtAvgLookupMs:           s.DHTAvgLookupMS,
		UltrapeerHitRate:         s.UltrapeerHitRate,
		StreamCacheBytes:         s.StreamCacheBytes,
		GroupPoolBytes:           s.GroupPoolBytes,
		LastGcAt:                 s.LastGCAt,
		LastGcReclaimedBytes:     s.LastGCReclaimedBytes,
		LastAuditAt:              s.LastAuditAt,
		LastAuditCorruptedChunks: s.LastAuditCorruptedChunks,
		LastAuditRepairedChunks:  s.LastAuditRepairedChunks,
		ActiveSwarms:             s.ActiveSwarms,
		BandwidthPolicy:          s.BandwidthPolicy,
		HeadlessSeedbox:          s.HeadlessSeedbox,
		MetricsAddr:              s.MetricsAddr,
		InternetReachability:     s.InternetReachability,
		InternetReachable:        s.InternetReachable,
		PortMapping:              s.PortMapping,
		NatReachabilityForced:    s.NATReachabilityForced,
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
