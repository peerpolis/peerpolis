package node

import (
	"context"
	"os"
	"time"

	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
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
