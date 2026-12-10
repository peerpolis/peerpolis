package node

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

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

type ultrapeerGroupAdapter struct {
	gm *control.GroupManager
}

func (a *ultrapeerGroupAdapter) ActiveGroupPeerCount(ctx context.Context, groupID string) int {
	peers, err := a.gm.ActiveGroupPeers(ctx, groupID)
	if err != nil {
		return 0
	}
	return len(peers)
}

type identityControlBridge struct {
	host *control.Host
	gm   *control.GroupManager
}

func (b *identityControlBridge) FullAddrs() []string {
	return b.host.FullAddrs()
}

func (b *identityControlBridge) OnDevicePaired(ctx context.Context, selfGroupID string, selfGroupSecret []byte, hostAddrs []string) error {
	return b.gm.JoinSelfGroupWithSecret(ctx, selfGroupID, selfGroupSecret, hostAddrs)
}

func (b *identityControlBridge) PropagateDeviceRevocation(ctx context.Context, rev *pbv1.DeviceRevocationEvent) (uint32, uint32, error) {
	return b.gm.PropagateDeviceRevocation(ctx, rev)
}

func (b *identityControlBridge) UserPeerIDs(userID string) []string {
	return b.gm.UserPeerIDs(userID)
}

func (b *identityControlBridge) RefreshLocalIdentity(ctx context.Context) error {
	return b.gm.RefreshLocalIdentity(ctx)
}

// Milestone 8 adapters bridging storage.StorageGC, storage.IntegrityAuditor, and diag.Collector
// to internal/data, internal/control, and internal/storage without circular package imports.

type activeStorageTrackerAdapter struct {
	engine *data.SwarmEngine
}

func (a *activeStorageTrackerAdapter) ActiveStorageSnapshot() storage.ActiveStorageSnapshot {
	if a.engine == nil {
		return storage.ActiveStorageSnapshot{}
	}
	streamDirs, poolDirs, dedupRoots := a.engine.ActiveStorageSnapshot()
	return storage.ActiveStorageSnapshot{
		ActiveStreamDirs: streamDirs,
		ActivePoolDirs:   poolDirs,
		ActiveDedupRoots: dedupRoots,
	}
}

func (a *activeStorageTrackerAdapter) IsDedupBlobActive(piecesRootHex string) bool {
	if a.engine == nil || a.engine.DedupStore() == nil {
		return false
	}
	return a.engine.DedupStore().IsBlobActive(piecesRootHex)
}

type swarmRepairBridgeAdapter struct {
	repo         *storage.Repository
	gm           *control.GroupManager
	engine       *data.SwarmEngine
	groupPoolDir string
}

func (a *swarmRepairBridgeAdapter) RepairPoolFile(ctx context.Context, groupID string, infoHashV2 []byte, piecesRoot []byte) error {
	manifest, err := a.repo.GetManifestByInfoHash(ctx, groupID, infoHashV2)
	if err != nil {
		return err
	}

	destDir := filepath.Join(a.groupPoolDir, "proactive", groupID, hex.EncodeToString(infoHashV2))
	if leases, lerr := a.repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHashV2); lerr == nil && len(leases) > 0 {
		l := leases[0]
		switch {
		case l.LeaseType == storage.LeaseTypeSelfBackup:
			destDir = filepath.Join(a.groupPoolDir, "self", groupID, hex.EncodeToString(infoHashV2))
		case manifest.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
			destDir = filepath.Join(a.groupPoolDir, "public", groupID, hex.EncodeToString(infoHashV2))
		case l.LeaseType == storage.LeaseTypeRedundancyHeal:
			destDir = filepath.Join(a.groupPoolDir, "heal", groupID, hex.EncodeToString(infoHashV2))
		}
	}

	// Collect healthy group seeders (observed PrivatePEX seeders + manifest owner + active group peers).
	var peers []data.PeerEndpoint
	seen := make(map[string]struct{})
	if a.gm != nil {
		for _, obs := range a.gm.ObservedSeeders(groupID, infoHashV2, 2*time.Hour) {
			if obs.PeerID == "" {
				continue
			}
			if _, dup := seen[obs.PeerID]; dup {
				continue
			}
			seen[obs.PeerID] = struct{}{}
			peers = append(peers, data.PeerEndpoint{
				Libp2pPeerID: obs.PeerID,
				DirectAddrs:  obs.DirectAddrs,
				IsSeeder:     true,
			})
		}
		if len(manifest.OwnerUserKey) == ed25519.PublicKeySize {
			if pubUID, derr := ppcrypto.DeriveUserID(ed25519.PublicKey(manifest.OwnerUserKey)); derr == nil {
				for _, pid := range a.gm.UserPeerIDs(pubUID) {
					if _, dup := seen[pid]; dup {
						continue
					}
					seen[pid] = struct{}{}
					peers = append(peers, data.PeerEndpoint{
						Libp2pPeerID: pid,
						IsSeeder:     true,
					})
				}
			}
		}
		if activePeers, aerr := a.gm.ActiveGroupPeers(ctx, groupID); aerr == nil {
			for _, pid := range activePeers {
				if pid == "" {
					continue
				}
				if _, dup := seen[pid]; dup {
					continue
				}
				seen[pid] = struct{}{}
				peers = append(peers, data.PeerEndpoint{
					Libp2pPeerID: pid,
					IsSeeder:     true,
				})
			}
		}
	}

	return a.engine.RepairPoolSwarm(ctx, groupID, manifest, piecesRoot, destDir, peers)
}

func (a *swarmRepairBridgeAdapter) HandleCorruptedStreamCache(ctx context.Context, groupID string, infoHashV2 []byte, localPath string) (bool, error) {
	return a.engine.HandleCorruptedStreamCache(ctx, groupID, infoHashV2, localPath)
}

type dataTelemetryAdapter struct {
	engine *data.SwarmEngine
}

func (a *dataTelemetryAdapter) SwarmTelemetrySnapshots() []diag.SwarmTelemetryEntry {
	if a.engine == nil {
		return nil
	}
	raw := a.engine.SwarmTelemetrySnapshots()
	out := make([]diag.SwarmTelemetryEntry, 0, len(raw))
	for _, s := range raw {
		out = append(out, diag.SwarmTelemetryEntry{
			GroupID:          s.GroupID,
			InfoHashV2Hex:    s.InfoHashV2Hex,
			Visibility:       s.Visibility,
			ClientPlane:      s.ClientPlane,
			ActivePeers:      uint32(max(s.ActivePeers, 0)),
			ConnectedSeeders: uint32(max(s.ConnectedSeeders, 0)),
			UploadRateBps:    s.UploadRateBps,
			DownloadRateBps:  s.DownloadRateBps,
			BytesUploaded:    uint64(max(s.BytesUploaded, 0)),
			BytesDownloaded:  uint64(max(s.BytesDownloaded, 0)),
			TotalBytes:       uint64(max(s.TotalBytes, 0)),
			CompletedBytes:   uint64(max(s.CompletedBytes, 0)),
			Complete:         s.Complete,
		})
	}
	return out
}

// connectionTelemetryAdapter bridges the control-plane connection inventory to the frozen
// diagnostics provider interface (Milestone 17).
type connectionTelemetryAdapter struct {
	host *control.Host
}

func (a connectionTelemetryAdapter) ConnectionSnapshots() []diag.ConnectionTelemetryEntry {
	if a.host == nil {
		return nil
	}
	raw := a.host.ConnectionSnapshots()
	if len(raw) == 0 {
		return nil
	}
	out := make([]diag.ConnectionTelemetryEntry, 0, len(raw))
	for _, c := range raw {
		out = append(out, diag.ConnectionTelemetryEntry{
			PeerID:          c.PeerID,
			PeerIDShort:     c.PeerIDShort,
			UserID:          c.UserID,
			Direction:       c.Direction,
			Transport:       c.Transport,
			Relayed:         c.Relayed,
			RemoteAddr:      c.RemoteAddr,
			OpenedAt:        c.OpenedAt,
			LastActivityAt:  c.LastActivityAt,
			Protocols:       append([]string(nil), c.Protocols...),
			ActiveStreams:   c.ActiveStreams,
			BytesIn:         c.BytesIn,
			BytesOut:        c.BytesOut,
			RateInBps:       c.RateInBps,
			RateOutBps:      c.RateOutBps,
			DiscoverySource: c.DiscoverySource,
			Limited:         c.Limited,
		})
	}
	return out
}

// trackerTelemetryAdapter bridges the data-plane tracker status registry to the frozen
// diagnostics provider interface (Milestone 17).
type trackerTelemetryAdapter struct {
	engine *data.SwarmEngine
}

func (a trackerTelemetryAdapter) TrackerStatusSnapshots() []diag.TrackerTelemetryEntry {
	if a.engine == nil {
		return nil
	}
	raw := a.engine.TrackerStatusSnapshots()
	if len(raw) == 0 {
		return nil
	}
	out := make([]diag.TrackerTelemetryEntry, 0, len(raw))
	for _, t := range raw {
		out = append(out, diag.TrackerTelemetryEntry{
			InfoHashHex:          t.InfoHashHex,
			TrackerID:            t.TrackerID,
			Host:                 t.Host,
			Protocol:             t.Protocol,
			Tier:                 t.Tier,
			Origin:               t.Origin,
			State:                t.State,
			LastResultAt:         t.LastResultAt,
			LastError:            t.LastError,
			NextAnnounceEstimate: t.NextAnnounceEstimate,
			SwarmSeeders:         t.SwarmSeeders,
			SwarmPeers:           t.SwarmPeers,
			Private:              t.Private,
			Injected:             t.Injected,
		})
	}
	return out
}

type storageTelemetryAdapter struct {
	gc   *storage.StorageGC
	repo *storage.Repository
}

func (a *storageTelemetryAdapter) DiskUsage() (uint64, uint64) {
	if a.gc == nil {
		return 0, 0
	}
	return a.gc.DiskUsage()
}

func (a *storageTelemetryAdapter) GetStorageHygieneState(ctx context.Context) (storage.StorageHygieneState, error) {
	if a.repo == nil {
		return storage.StorageHygieneState{}, nil
	}
	return a.repo.GetStorageHygieneState(ctx)
}

func (a *storageTelemetryAdapter) LastAuditStats() (storage.AuditStats, bool) {
	if a.gc == nil {
		return storage.AuditStats{}, false
	}
	return a.gc.LastAuditStats()
}

type libraryTelemetryAdapter struct {
	node *Node
}

func (a *libraryTelemetryAdapter) LibraryTelemetry(ctx context.Context) (diag.LibraryTelemetrySnapshot, error) {
	if a == nil || a.node == nil {
		return diag.LibraryTelemetrySnapshot{}, nil
	}
	pol := a.node.currentLibraryPolicy()
	snap := diag.LibraryTelemetrySnapshot{
		AutoPromote:               pol.AutoPromote,
		AutoPromoteOrigins:        append([]string(nil), pol.AutoPromoteOrigins...),
		AutoPromoteMaxFileBytes:   pol.AutoPromoteMaxFileBytes,
		AutoPromoteMaxAlbumBytes:  pol.AutoPromoteMaxAlbumBytes,
		AutoPromoteMaxTotalBytes:  pol.AutoPromoteMaxTotalBytes,
		AutoPromoteMinFreeBytes:   pol.AutoPromoteMinFreeBytes,
		AutoPromoteMinFreePercent: pol.AutoPromoteMinFreePercent,
		AutoPromotePinKind:        pol.AutoPromotePinKind,
	}
	if a.node.swarmEngine != nil {
		snap.Counters = a.node.swarmEngine.PromotionMetricsSnapshot()
	}
	if a.node.library != nil {
		if stats, err := a.node.library.Stats(ctx); err == nil {
			snap.LibraryItems = stats.Items
			snap.LibraryBytes = stats.Bytes
			snap.LibraryDedupeHits = stats.DedupeHits
			snap.LibraryDuplicatesPreventedBytes = stats.DuplicatesPreventedBytes
			snap.LibraryAutoCachePins = stats.PinsAutoCache
		}
	}
	if a.node.libraryAuditor != nil {
		if state, ok := a.node.libraryAuditor.LastAuditState(); ok {
			snap.AuditAvailable = true
			snap.AuditAt = state.CompletedAt
			snap.AuditOrphanFiles = state.OrphanFiles
			snap.AuditOrphanBytes = state.OrphanBytes
			snap.AuditReclaimedBytes = state.ReclaimedBytes
		}
	}
	return snap, nil
}

type youtubeTelemetryAdapter struct {
	node *Node
}

func (a *youtubeTelemetryAdapter) YouTubeTelemetry(ctx context.Context) (diag.YouTubeTelemetrySnapshot, error) {
	if a == nil || a.node == nil || a.node.youtube == nil {
		return diag.YouTubeTelemetrySnapshot{}, nil
	}
	t := a.node.youtube.Telemetry(ctx)
	return diag.YouTubeTelemetrySnapshot{
		Enabled:              t.Enabled,
		CapabilityState:      t.CapabilityState,
		YtDlpVersion:         t.YtDlpVersion,
		FFmpegAvailable:      t.FFmpegAvailable,
		ActiveJobs:           t.ActiveJobs,
		QueuedJobs:           t.QueuedJobs,
		SearchesTotal:        t.SearchesTotal,
		SearchFailuresTotal:  t.SearchFailuresTotal,
		DownloadsReadyTotal:  t.DownloadsReadyTotal,
		DownloadsErrorTotal:  t.DownloadsErrorTotal,
		BytesDownloaded:      t.BytesDownloaded,
		RateLimitedTotal:     t.RateLimitedTotal,
		StreamRefreshesTotal: t.StreamRefreshesTotal,
	}, nil
}

// Milestone 9 adapter bridging internal/session.GroupDirectory to storage.Repository.
type sessionGroupDirectoryAdapter struct {
	repo *storage.Repository
}

func (a *sessionGroupDirectoryAdapter) GetGroup(ctx context.Context, groupID string) (*storage.GroupRecord, error) {
	return a.repo.GetGroup(ctx, groupID)
}

func (a *sessionGroupDirectoryAdapter) IsGroupMember(ctx context.Context, groupID, userID string) (bool, error) {
	_, err := a.repo.GetGroupMember(ctx, groupID, userID)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (a *sessionGroupDirectoryAdapter) IsDeviceRevoked(ctx context.Context, deviceID string, nodePubKey, devicePubKey []byte) (bool, error) {
	if deviceID != "" {
		if rev, err := a.repo.IsDeviceRevoked(ctx, deviceID); err != nil {
			return false, err
		} else if rev {
			return true, nil
		}
	}
	if len(nodePubKey) > 0 {
		if rev, err := a.repo.IsDevicePubKeyRevoked(ctx, nodePubKey); err != nil {
			return false, err
		} else if rev {
			return true, nil
		}
	}
	if len(devicePubKey) > 0 {
		if rev, err := a.repo.IsDevicePubKeyRevoked(ctx, devicePubKey); err != nil {
			return false, err
		} else if rev {
			return true, nil
		}
	}
	return false, nil
}
