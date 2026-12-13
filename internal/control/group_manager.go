package control

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	defaultRotationCheckInterval = time.Minute
	defaultDiscoveryInterval     = 5 * time.Minute
	selfGroupDefaultName         = "Personal Self-Group"
	maxPrivatePEXClockSkew       = 10 * time.Minute

	// PublicGroupID is the deterministic well-known GroupID for Tier Global (GROUP_TIER_PUBLIC)
	// per SPEC.md Section 1.1 & 2.2.
	PublicGroupID = "peerpolis-public-global"
	// PublicGroupDefaultName is the default human-readable name for the canonical Public Group.
	PublicGroupDefaultName = "PeerPolis Public"
)

// privatePEXMagicPrefix distinguishes encrypted PrivatePEXAnnouncement payloads from raw GroupEvent
// payloads inside EncryptedGroupEnvelope.Ciphertext. Starting with 0x00 (illegal protobuf3 wire tag)
// prevents any collision with GroupEvent while keeping 100% compatibility with M1 wire envelopes.
var privatePEXMagicPrefix = []byte{0x00, 'P', 'E', 'X', 0x01}

// PrivatePEXHandler receives cryptographically verified PrivatePEXAnnouncements from group GossipSub.
type PrivatePEXHandler func(ctx context.Context, ann *pbv1.PrivatePEXAnnouncement)

// CatalogIndexer indexes and removes manifests in the local FTS5 search catalog.
// Satisfied by search.LocalFTSIndex without creating circular package imports.
type CatalogIndexer interface {
	IndexManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest) error
	RemoveManifest(ctx context.Context, groupID string, manifestID string) error
}

// ChannelReleaseHook receives verified CHANNEL_RELEASE events after SQLite persistence and FTS5 indexing.
type ChannelReleaseHook func(ctx context.Context, groupID string, release *pbv1.ChannelReleaseEvent)

// GroupEventHook receives every newly persisted and projected GroupEvent for groupID.
type GroupEventHook func(ctx context.Context, groupID string, ev *pbv1.GroupEvent)

// GroupLifecycleHook observes a successful local group creation or join. Implementations must
// return promptly: Milestone 12 uses it only to enqueue reconciliation work.
type GroupLifecycleHook func(ctx context.Context, groupID string)

// AuthenticatedPeer records a verified libp2p PeerID <-> UserID binding established via DeviceCertificate.
type AuthenticatedPeer struct {
	PeerID     peer.ID
	UserID     string
	UserPubKey []byte
	DeviceName string
}

// ObservedPEXPeer captures a verified PrivatePEXAnnouncement observed in a group.
type ObservedPEXPeer struct {
	GroupID     string
	InfoHashV2  []byte
	PeerID      string
	UserID      string
	DirectAddrs []string
	IsSeeder    bool
	Timestamp   int64
	ObservedAt  int64
}

// GroupManagerConfig tunes GroupManager lifecycle behavior and testability.
type GroupManagerConfig struct {
	Clock                 func() time.Time
	AutoEnsureSelfGroup   bool
	RotationCheckInterval time.Duration
	DiscoveryInterval     time.Duration
	Logger                *slog.Logger
}

type groupRuntime struct {
	groupID       string
	dayBucket     int64
	rendezvousHex string
	topicName     string
	topic         *pubsub.Topic
	sub           *pubsub.Subscription
	cancel        context.CancelFunc
}

// GroupManager manages trust circles (Tier 0 & Tier N), encrypted GossipSub topics,
// rotating RendezvousKeys, and Merkle-DAG event synchronization.
type GroupManager struct {
	host     *Host
	repo     *storage.Repository
	identity *ppcrypto.Identity
	clock    func() time.Time
	logger   *slog.Logger

	rotationInterval  time.Duration
	discoveryInterval time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// eventMu serializes SQLite read-validate-persist transitions in validateAndPersistEvent
	// so concurrent GossipSub and /peerpolis/sync/1.0.0 deliveries of the same event or
	// channel release cannot race on monotonic sequence/version checks. Never held across
	// external hooks or subscriber notifications.
	eventMu sync.Mutex

	continuityMu sync.Mutex
	continuity   map[string]*continuityPublishState

	inventoryMu sync.Mutex
	inventory   map[string]*libraryInventoryPublishState

	mu                 sync.RWMutex
	runtimes           map[string]*groupRuntime
	subscribers        map[string][]chan *pbv1.GroupEvent
	syncInFlight       map[string]struct{}
	peerUsers          map[peer.ID]AuthenticatedPeer
	syncedGroupPeers   map[string]map[peer.ID]struct{}
	pexObserved        map[string]map[string]ObservedPEXPeer // key1: groupID|infoHashHex, key2: peerID
	pexHandler         PrivatePEXHandler
	catalogIndexer     CatalogIndexer
	channelReleaseHook ChannelReleaseHook
	eventHook          GroupEventHook
	groupLifecycleHook GroupLifecycleHook
	closed             bool
}

// NewGroupManager initializes the Control Plane GroupManager, attaches the /peerpolis/sync/1.0.0
// handler, restores persisted groups from SQLite, and optionally ensures the Tier 0 Self-Group.
func NewGroupManager(ctx context.Context, host *Host, repo *storage.Repository, cfg GroupManagerConfig) (*GroupManager, error) {
	if host == nil || repo == nil {
		return nil, errors.New("new group manager: host and repository are required")
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	rotInterval := cfg.RotationCheckInterval
	if rotInterval <= 0 {
		rotInterval = defaultRotationCheckInterval
	}
	discInterval := cfg.DiscoveryInterval
	if discInterval <= 0 {
		discInterval = defaultDiscoveryInterval
	}

	gmCtx, cancel := context.WithCancel(context.Background())
	gm := &GroupManager{
		host:              host,
		repo:              repo,
		identity:          host.Identity(),
		clock:             clock,
		logger:            logger,
		rotationInterval:  rotInterval,
		discoveryInterval: discInterval,
		ctx:               gmCtx,
		cancel:            cancel,
		runtimes:          make(map[string]*groupRuntime),
		subscribers:       make(map[string][]chan *pbv1.GroupEvent),
		syncInFlight:      make(map[string]struct{}),
		peerUsers:         make(map[peer.ID]AuthenticatedPeer),
		syncedGroupPeers:  make(map[string]map[peer.ID]struct{}),
		pexObserved:       make(map[string]map[string]ObservedPEXPeer),
	}

	gm.peerUsers[host.PeerID()] = AuthenticatedPeer{
		PeerID:     host.PeerID(),
		UserID:     gm.identity.UserID(),
		UserPubKey: gm.identity.UserPublicKey(),
		DeviceName: gm.identity.DeviceCertificate().GetDeviceName(),
	}

	// Milestone 17: bulk PeerID -> UserID resolution for the connection diagnostics
	// snapshot. One gm.mu.RLock() serves every requested peer ID; it never runs under a
	// libp2p network lock.
	host.SetPeerUserIDResolver(gm.resolvePeerUserIDs)

	nowUnix := clock().UTC().Unix()
	if err := repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID:      gm.identity.UserID(),
		UserPubKey:  gm.identity.UserPublicKey(),
		DisplayName: gm.identity.DeviceCertificate().GetDeviceName(),
		FirstSeenAt: nowUnix,
		LastSeenAt:  nowUnix,
	}); err != nil {
		cancel()
		return nil, fmt.Errorf("new group manager: upsert local peer: %w", err)
	}

	// Register Merkle-DAG sync handler and peer-reconnect sync hook.
	host.Raw().SetStreamHandler(SyncProtocolID, gm.handleSyncStream)
	host.SetOnPeerConnected(gm.onPeerConnected)

	// Restore all persisted groups from SQLite and rejoin their GossipSub topics.
	groups, err := repo.ListGroups(ctx)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("new group manager: load persisted groups: %w", err)
	}
	for i := range groups {
		g := groups[i]
		if err := gm.ensureGroupTopic(&g); err != nil {
			cancel()
			return nil, fmt.Errorf("new group manager: rejoin group %s: %w", g.GroupID, err)
		}
	}

	if cfg.AutoEnsureSelfGroup {
		if _, err := gm.EnsureSelfGroup(ctx); err != nil {
			cancel()
			return nil, fmt.Errorf("new group manager: ensure self group: %w", err)
		}
	}

	return gm, nil
}

// Run executes background topic day-bucket rollover and DHT discovery loops until ctx is canceled.
func (gm *GroupManager) Run(ctx context.Context) error {
	rotTicker := time.NewTicker(gm.rotationInterval)
	defer rotTicker.Stop()

	discTicker := time.NewTicker(gm.discoveryInterval)
	defer discTicker.Stop()

	// Perform an initial best-effort DHT rendezvous advertise on startup.
	gm.advertiseAndDiscoverAll(ctx)

	for {
		select {
		case <-ctx.Done():
			return gm.Close()
		case <-gm.ctx.Done():
			return nil
		case <-rotTicker.C:
			if err := gm.CheckTopicRotation(ctx); err != nil {
				gm.logger.Warn("topic rotation check failed", "err", err)
			}
		case <-discTicker.C:
			gm.advertiseAndDiscoverAll(ctx)
		}
	}
}

// EnsureSelfGroup deterministically creates or loads the local user's Tier 0 (GROUP_TIER_SELF) group.
func (gm *GroupManager) EnsureSelfGroup(ctx context.Context) (string, error) {
	groupID, err := gm.identity.SelfGroupID()
	if err != nil {
		return "", fmt.Errorf("ensure self group: %w", err)
	}
	secret, err := gm.identity.DeriveSelfGroupSecret()
	if err != nil {
		return "", fmt.Errorf("ensure self group: %w", err)
	}
	nowUnix := gm.clock().UTC().Unix()
	rec := storage.GroupRecord{
		GroupID:     groupID,
		Name:        selfGroupDefaultName,
		Tier:        pbv1.GroupTier_GROUP_TIER_SELF,
		KeyEpoch:    1,
		GroupSecret: secret,
		CreatedAt:   nowUnix,
	}
	if err := gm.repo.EnsureGroup(ctx, rec); err != nil {
		return "", fmt.Errorf("ensure self group: %w", err)
	}
	if err := gm.repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          groupID,
		UserID:           gm.identity.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		ContractAccepted: true,
		JoinedAt:         nowUnix,
	}); err != nil {
		return "", fmt.Errorf("ensure self group: upsert self member: %w", err)
	}

	stored, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return "", fmt.Errorf("ensure self group: reload group: %w", err)
	}
	if _, cerr := gm.repo.GetActiveGroupContract(ctx, groupID); errors.Is(cerr, storage.ErrNotFound) && gm.identity.HasRootKey() {
		selfContract := &pbv1.GroupContract{
			ContractId:             groupID + ":v1",
			GroupId:                groupID,
			Version:                1,
			EffectiveAt:            nowUnix,
			AllowPublicSwarmBridge: false,
			DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		}
		if serr := gm.identity.SignGroupContract(selfContract); serr != nil {
			return "", fmt.Errorf("ensure self group: sign contract: %w", serr)
		}
		if uerr := gm.repo.UpsertGroupContract(ctx, selfContract); uerr != nil {
			return "", fmt.Errorf("ensure self group: persist contract: %w", uerr)
		}
	}
	if err := gm.ensureGroupTopic(stored); err != nil {
		return "", fmt.Errorf("ensure self group: join topic: %w", err)
	}
	return groupID, nil
}

// EnsurePublicGroup opts into the canonical Tier Global Public Group (GROUP_TIER_PUBLIC)
// with group_secret = NULL (SPEC.md Section 5.2) and default visibility SWARM_VISIBILITY_PUBLIC_OPEN.
// Optional bootstrapAddrs are dialed best-effort so the peer can connect to Public Ultrapeers.
func (gm *GroupManager) EnsurePublicGroup(
	ctx context.Context,
	name string,
	localPoolCapBytes uint64,
	bootstrapAddrs []string,
) (*pbv1.GroupSummary, error) {
	groupName := strings.TrimSpace(name)
	if groupName == "" {
		groupName = PublicGroupDefaultName
	}

	nowUnix := gm.clock().UTC().Unix()
	rec := storage.GroupRecord{
		GroupID:           PublicGroupID,
		Name:              groupName,
		Tier:              pbv1.GroupTier_GROUP_TIER_PUBLIC,
		KeyEpoch:          1,
		GroupSecret:       nil, // NULL for Public group per SPEC.md Section 5.2
		LocalPoolCapBytes: localPoolCapBytes,
		CreatedAt:         nowUnix,
	}
	if err := gm.repo.EnsureGroup(ctx, rec); err != nil {
		return nil, fmt.Errorf("ensure public group: %w", err)
	}
	if localPoolCapBytes > 0 {
		if err := gm.repo.UpdateGroupPoolCap(ctx, PublicGroupID, localPoolCapBytes); err != nil {
			return nil, fmt.Errorf("ensure public group: set pool cap: %w", err)
		}
	}
	if err := gm.repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          PublicGroupID,
		UserID:           gm.identity.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_MEMBER,
		ContractAccepted: true,
		JoinedAt:         nowUnix,
	}); err != nil {
		return nil, fmt.Errorf("ensure public group: upsert local member: %w", err)
	}

	if _, cerr := gm.repo.GetActiveGroupContract(ctx, PublicGroupID); errors.Is(cerr, storage.ErrNotFound) {
		pubContract := &pbv1.GroupContract{
			ContractId:             PublicGroupID + ":v1",
			GroupId:                PublicGroupID,
			Version:                1,
			EffectiveAt:            nowUnix,
			AllowPublicSwarmBridge: false,
			DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN,
		}
		if serr := gm.identity.SignGroupContract(pubContract); serr != nil {
			return nil, fmt.Errorf("ensure public group: sign contract: %w", serr)
		}
		if uerr := gm.repo.UpsertGroupContract(ctx, pubContract); uerr != nil {
			return nil, fmt.Errorf("ensure public group: persist contract: %w", uerr)
		}
	}

	for _, addrStr := range bootstrapAddrs {
		trimmed := strings.TrimSpace(addrStr)
		if trimmed == "" {
			continue
		}
		if _, cerr := gm.host.ConnectMultiaddr(ctx, trimmed); cerr != nil {
			gm.logger.Debug("ensure public group: bootstrap connect failed", "addr", trimmed, "err", cerr)
		}
	}

	return gm.groupSummary(ctx, PublicGroupID)
}

// CreateGroup creates a new Tier 0, Tier 1 (Dyadic), or Tier N (Private) group with default
// strict ISOLATED visibility governance (allow_public_swarm_bridge = false).
func (gm *GroupManager) CreateGroup(
	ctx context.Context,
	name string,
	tier pbv1.GroupTier,
	localPoolCapBytes uint64,
) (*pbv1.GroupSummary, error) {
	return gm.CreateGroupWithPolicy(ctx, name, tier, localPoolCapBytes, false, pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED)
}

// CreateGroupWithPolicy creates a new group with explicit SwarmVisibility governance settings,
// validates tier invariants via contract.ValidateContractVisibility, persists the initial signed
// GroupContract, and emits MEMBER_UPDATE + CONTRACT_UPDATE genesis events.
func (gm *GroupManager) CreateGroupWithPolicy(
	ctx context.Context,
	name string,
	tier pbv1.GroupTier,
	localPoolCapBytes uint64,
	allowPublicSwarmBridge bool,
	defaultVisibility pbv1.SwarmVisibility,
) (*pbv1.GroupSummary, error) {
	if tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if allowPublicSwarmBridge {
			return nil, fmt.Errorf("create group: %w", contract.ErrSelfGroupBridgeForbidden)
		}
		if defaultVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED &&
			defaultVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
			return nil, fmt.Errorf("create group: %w", contract.ErrSelfGroupBridgeForbidden)
		}
		gid, err := gm.EnsureSelfGroup(ctx)
		if err != nil {
			return nil, err
		}
		return gm.groupSummary(ctx, gid)
	}
	if tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		resolvedDefault := defaultVisibility
		if resolvedDefault == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			resolvedDefault = pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN
		}
		previewContract := &pbv1.GroupContract{
			AllowPublicSwarmBridge: allowPublicSwarmBridge,
			DefaultSwarmVisibility: resolvedDefault,
		}
		if err := contract.ValidateContractVisibility(tier, previewContract); err != nil {
			return nil, fmt.Errorf("create group: %w", err)
		}
		return gm.EnsurePublicGroup(ctx, name, localPoolCapBytes, nil)
	}
	if name == "" {
		return nil, errors.New("create group: name must not be empty")
	}
	if tier != pbv1.GroupTier_GROUP_TIER_PRIVATE && tier != pbv1.GroupTier_GROUP_TIER_DYADIC {
		return nil, fmt.Errorf("create group: unsupported tier %s", tier.String())
	}

	resolvedDefault := defaultVisibility
	if resolvedDefault == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		var derr error
		resolvedDefault, derr = contract.DefaultSwarmVisibilityForTier(tier)
		if derr != nil {
			return nil, fmt.Errorf("create group: %w", derr)
		}
	}

	previewContract := &pbv1.GroupContract{
		AllowPublicSwarmBridge: allowPublicSwarmBridge,
		DefaultSwarmVisibility: resolvedDefault,
	}
	if err := contract.ValidateContractVisibility(tier, previewContract); err != nil {
		return nil, fmt.Errorf("create group: %w", err)
	}

	groupID, err := ppcrypto.GenerateGroupID()
	if err != nil {
		return nil, fmt.Errorf("create group: %w", err)
	}
	secret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		return nil, fmt.Errorf("create group: %w", err)
	}

	nowUnix := gm.clock().UTC().Unix()
	rec := storage.GroupRecord{
		GroupID:           groupID,
		Name:              name,
		Tier:              tier,
		KeyEpoch:          1,
		GroupSecret:       secret,
		LocalPoolCapBytes: localPoolCapBytes,
		CreatedAt:         nowUnix,
	}
	if err := gm.repo.CreateGroup(ctx, rec); err != nil {
		return nil, err
	}
	if err := gm.repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          groupID,
		UserID:           gm.identity.UserID(),
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		ContractAccepted: true,
		JoinedAt:         nowUnix,
	}); err != nil {
		return nil, err
	}

	initialContract := &pbv1.GroupContract{
		ContractId:             groupID + ":v1",
		GroupId:                groupID,
		Version:                1,
		EffectiveAt:            nowUnix,
		AllowPublicSwarmBridge: allowPublicSwarmBridge,
		DefaultSwarmVisibility: resolvedDefault,
	}
	if err := gm.identity.SignGroupContract(initialContract); err != nil {
		return nil, fmt.Errorf("create group %s: sign initial contract: %w", groupID, err)
	}
	if err := gm.repo.UpsertGroupContract(ctx, initialContract); err != nil {
		return nil, fmt.Errorf("create group %s: persist initial contract: %w", groupID, err)
	}

	if err := gm.ensureGroupTopic(&rec); err != nil {
		return nil, fmt.Errorf("create group %s: join topic: %w", groupID, err)
	}

	memberPayload, err := ppcrypto.MarshalDeterministic(&pbv1.GroupMember{
		UserPubKey:       gm.identity.UserPublicKey(),
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		JoinedAt:         nowUnix,
		ContractAccepted: true,
	})
	if err != nil {
		return nil, fmt.Errorf("create group %s: marshal creator member: %w", groupID, err)
	}
	if _, err := gm.PublishEvent(ctx, groupID, "MEMBER_UPDATE", memberPayload); err != nil {
		return nil, fmt.Errorf("create group %s: publish genesis event: %w", groupID, err)
	}

	contractPayload, err := ppcrypto.MarshalDeterministic(initialContract)
	if err != nil {
		return nil, fmt.Errorf("create group %s: marshal initial contract: %w", groupID, err)
	}
	if _, err := gm.PublishEvent(ctx, groupID, "CONTRACT_UPDATE", contractPayload); err != nil {
		return nil, fmt.Errorf("create group %s: publish initial contract event: %w", groupID, err)
	}

	summary, err := gm.groupSummary(ctx, groupID)
	if err != nil {
		return nil, err
	}
	gm.notifyGroupLifecycle(ctx, groupID)
	return summary, nil
}

// CreateInvite mints a signed Tier 1/N invite token carrying the active GroupSecret
// and this node's current libp2p multiaddrs.
func (gm *GroupManager) CreateInvite(ctx context.Context, groupID string, ttl time.Duration) (string, int64, error) {
	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return "", 0, fmt.Errorf("create invite %s: %w", groupID, err)
	}
	return CreateInviteToken(
		gm.identity,
		group.GroupID,
		group.Name,
		group.Tier,
		group.KeyEpoch,
		group.GroupSecret,
		gm.host.FullAddrs(),
		gm.clock(),
		ttl,
	)
}

// JoinGroupWithInvite verifies a signed invite token, persists group credentials in SQLite,
// subscribes to the encrypted GossipSub topic, dials bootstrap peers, syncs the DAG, and
// publishes a MEMBER_UPDATE event announcing the joiner.
func (gm *GroupManager) JoinGroupWithInvite(ctx context.Context, inviteToken []byte) (*pbv1.GroupSummary, error) {
	now := gm.clock()
	inv, err := ParseAndVerifyInvite(inviteToken, now)
	if err != nil {
		return nil, fmt.Errorf("join group: %w", err)
	}

	inviterUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(inv.InviterUserPubKey))
	if err != nil {
		return nil, fmt.Errorf("join group: derive inviter user_id: %w", err)
	}
	nowUnix := now.UTC().Unix()

	if err := gm.repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID:      inviterUserID,
		UserPubKey:  inv.InviterUserPubKey,
		FirstSeenAt: nowUnix,
		LastSeenAt:  nowUnix,
	}); err != nil {
		return nil, fmt.Errorf("join group: upsert inviter peer: %w", err)
	}

	rec := storage.GroupRecord{
		GroupID:     inv.GroupId,
		Name:        inv.GroupName,
		Tier:        inv.Tier,
		KeyEpoch:    inv.KeyEpoch,
		GroupSecret: inv.GroupSecret,
		CreatedAt:   nowUnix,
	}
	if err := gm.repo.EnsureGroup(ctx, rec); err != nil {
		return nil, fmt.Errorf("join group: persist group: %w", err)
	}
	if err := gm.repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          inv.GroupId,
		UserID:           inviterUserID,
		Role:             pbv1.GroupRole_GROUP_ROLE_ADMIN,
		ContractAccepted: true,
		JoinedAt:         inv.IssuedAt,
	}); err != nil {
		return nil, fmt.Errorf("join group: upsert inviter member: %w", err)
	}
	localRole := pbv1.GroupRole_GROUP_ROLE_MEMBER
	if inviterUserID == gm.identity.UserID() {
		localRole = pbv1.GroupRole_GROUP_ROLE_ADMIN
	}
	if err := gm.repo.UpsertGroupMember(ctx, storage.GroupMemberRecord{
		GroupID:          inv.GroupId,
		UserID:           gm.identity.UserID(),
		Role:             localRole,
		ContractAccepted: true,
		JoinedAt:         nowUnix,
	}); err != nil {
		return nil, fmt.Errorf("join group: upsert local member: %w", err)
	}

	stored, err := gm.repo.GetGroup(ctx, inv.GroupId)
	if err != nil {
		return nil, fmt.Errorf("join group: reload group: %w", err)
	}
	if err := gm.ensureGroupTopic(stored); err != nil {
		return nil, fmt.Errorf("join group: join topic: %w", err)
	}

	// Dial bootstrap peer(s) and perform immediate Merkle-DAG catch-up sync.
	var syncedPeers []peer.ID
	for _, addrStr := range inv.BootstrapAddrs {
		pid, cerr := gm.host.ConnectMultiaddr(ctx, addrStr)
		if cerr != nil {
			gm.logger.Debug("join group: bootstrap connect attempt failed", "addr", addrStr, "err", cerr)
			continue
		}
		if pid == gm.host.PeerID() {
			continue
		}
		if serr := gm.SyncGroupWithPeer(ctx, inv.GroupId, pid); serr != nil {
			gm.logger.Warn("join group: initial DAG sync failed", "group_id", inv.GroupId, "peer_id", pid.String(), "err", serr)
			continue
		}
		syncedPeers = append(syncedPeers, pid)
		break
	}

	// Announce our own membership in the group's Merkle-DAG.
	memberPayload, err := ppcrypto.MarshalDeterministic(&pbv1.GroupMember{
		UserPubKey:       gm.identity.UserPublicKey(),
		Role:             localRole,
		JoinedAt:         nowUnix,
		ContractAccepted: true,
	})
	if err != nil {
		return nil, fmt.Errorf("join group: marshal member update: %w", err)
	}
	if _, err := gm.PublishEvent(ctx, inv.GroupId, "MEMBER_UPDATE", memberPayload); err != nil {
		return nil, fmt.Errorf("join group: publish member update: %w", err)
	}

	// Push our newly published MEMBER_UPDATE via sync to bootstrap peer so convergence does not wait on mesh formation.
	for _, pid := range syncedPeers {
		if serr := gm.SyncGroupWithPeer(ctx, inv.GroupId, pid); serr != nil {
			gm.logger.Debug("join group: post-join sync push failed", "peer_id", pid.String(), "err", serr)
		}
	}

	summary, err := gm.groupSummary(ctx, inv.GroupId)
	if err != nil {
		return nil, err
	}
	gm.notifyGroupLifecycle(ctx, inv.GroupId)
	return summary, nil
}

// PublishEvent signs a new GroupEvent linked to current SQLite DAG heads, persists it,
// seals it in an EncryptedGroupEnvelope (XChaCha20-Poly1305), and publishes it to GossipSub.
func (gm *GroupManager) PublishEvent(ctx context.Context, groupID string, eventType string, payload []byte) (*pbv1.GroupEvent, error) {
	if groupID == "" || eventType == "" {
		return nil, errors.New("publish event: group_id and event_type must not be empty")
	}

	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: %w", groupID, err)
	}
	if err := gm.ensureGroupTopic(group); err != nil {
		return nil, fmt.Errorf("publish event %s: ensure topic: %w", groupID, err)
	}

	heads, err := gm.repo.GetGroupHeadEventIDs(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: get heads: %w", groupID, err)
	}

	ev := &pbv1.GroupEvent{
		GroupId:        groupID,
		KeyEpoch:       group.KeyEpoch,
		ParentEventIds: heads,
		Timestamp:      gm.clock().UTC().Unix(),
		EventType:      eventType,
		Payload:        append([]byte(nil), payload...),
	}
	if err := gm.identity.SignGroupEvent(ev); err != nil {
		return nil, fmt.Errorf("publish event %s: sign: %w", groupID, err)
	}

	inserted, _, err := gm.validateAndPersistEvent(ctx, group, ev)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: %w", groupID, err)
	}

	// GROUP_TIER_PUBLIC has group_secret = NULL and avoids global GossipSub/DAG flooding
	// (discovery uses federated Ultrapeer Search over /peerpolis/search/1.0.0 per SPEC.md Section 4.2).
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		_ = inserted
		return ev, nil
	}

	evBytes, err := ppcrypto.MarshalDeterministic(ev)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: marshal event: %w", groupID, err)
	}
	env, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, evBytes)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: seal envelope: %w", groupID, err)
	}
	envBytes, err := ppcrypto.MarshalDeterministic(env)
	if err != nil {
		return nil, fmt.Errorf("publish event %s: marshal envelope: %w", groupID, err)
	}

	gm.mu.RLock()
	rt := gm.runtimes[groupID]
	gm.mu.RUnlock()
	if rt != nil && rt.topic != nil {
		if err := rt.topic.Publish(ctx, envBytes); err != nil && !errors.Is(err, context.Canceled) {
			gm.logger.Warn("gossipsub publish failed (event persisted locally for DAG sync)", "group_id", groupID, "event_id", ev.EventId, "err", err)
		}
	}

	_ = inserted
	return ev, nil
}

// PublishManifest signs (if needed), enforces group visibility policy, persists files_catalog,
// and publishes a MANIFEST_PUBLISH GroupEvent into groupID.
func (gm *GroupManager) PublishManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest) (*pbv1.GroupEvent, error) {
	if manifest == nil {
		return nil, errors.New("publish manifest: nil manifest")
	}
	payload, err := ppcrypto.MarshalDeterministic(manifest)
	if err != nil {
		return nil, fmt.Errorf("publish manifest %s: marshal: %w", groupID, err)
	}
	return gm.PublishEvent(ctx, groupID, "MANIFEST_PUBLISH", payload)
}

// RevokeManifest emits a signed MANIFEST_REVOKE GroupEvent removing manifestID from the group's FTS5 catalog.
func (gm *GroupManager) RevokeManifest(ctx context.Context, groupID string, manifestID string) (*pbv1.GroupEvent, error) {
	trimmed := strings.TrimSpace(manifestID)
	if trimmed == "" {
		return nil, errors.New("revoke manifest: manifest_id must not be empty")
	}
	return gm.PublishEvent(ctx, groupID, "MANIFEST_REVOKE", []byte(trimmed))
}

// SetCatalogIndexer wires a SearchIndex implementation for MANIFEST_PUBLISH, MANIFEST_REVOKE,
// and CHANNEL_RELEASE catalog lifecycle updates.
func (gm *GroupManager) SetCatalogIndexer(idx CatalogIndexer) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.catalogIndexer = idx
}

// SetChannelReleaseHook registers a callback invoked after verified CHANNEL_RELEASE persistence and indexing.
func (gm *GroupManager) SetChannelReleaseHook(fn ChannelReleaseHook) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.channelReleaseHook = fn
}

// SetPrivatePEXHandler registers a callback receiving verified PrivatePEXAnnouncements from GossipSub.
func (gm *GroupManager) SetPrivatePEXHandler(fn PrivatePEXHandler) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.pexHandler = fn
}

// SetEventHook registers a callback invoked after any newly persisted GroupEvent is projected.
func (gm *GroupManager) SetEventHook(fn GroupEventHook) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.eventHook = fn
}

// SetGroupLifecycleHook registers a callback invoked after a group is locally created or joined.
func (gm *GroupManager) SetGroupLifecycleHook(fn GroupLifecycleHook) {
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.groupLifecycleHook = fn
}

// notifyGroupLifecycle fires the lifecycle hook without holding gm.mu so callbacks may safely
// re-enter the GroupManager (e.g. GetGroupAndContract) without deadlocking.
func (gm *GroupManager) notifyGroupLifecycle(ctx context.Context, groupID string) {
	gm.mu.RLock()
	hook := gm.groupLifecycleHook
	gm.mu.RUnlock()
	if hook == nil {
		return
	}
	hook(ctx, groupID)
}

// SetGroupPoolCap updates local_pool_cap_bytes for groupID and returns the updated GroupSummary.
func (gm *GroupManager) SetGroupPoolCap(ctx context.Context, groupID string, capBytes uint64) (*pbv1.GroupSummary, error) {
	if err := gm.repo.UpdateGroupPoolCap(ctx, groupID, capBytes); err != nil {
		return nil, fmt.Errorf("set group pool cap %s: %w", groupID, err)
	}
	return gm.groupSummary(ctx, groupID)
}

// PublishContractUpdate validates visibility invariants, signs c with the local UserKey,
// persists it, and broadcasts a CONTRACT_UPDATE GroupEvent in groupID.
func (gm *GroupManager) PublishContractUpdate(ctx context.Context, groupID string, c *pbv1.GroupContract) (*pbv1.GroupEvent, error) {
	if c == nil {
		return nil, errors.New("publish contract update: nil contract")
	}
	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("publish contract update %s: %w", groupID, err)
	}
	cloned := proto.Clone(c).(*pbv1.GroupContract)
	cloned.GroupId = groupID
	if cloned.EffectiveAt <= 0 {
		cloned.EffectiveAt = gm.clock().UTC().Unix()
	}
	if cloned.Version == 0 {
		cloned.Version = 1
	}
	if cloned.ContractId == "" {
		cloned.ContractId = fmt.Sprintf("%s:v%d", groupID, cloned.Version)
	}
	if err := contract.ValidateContractVisibility(group.Tier, cloned); err != nil {
		return nil, fmt.Errorf("publish contract update %s: %w", groupID, err)
	}
	if err := gm.identity.SignGroupContract(cloned); err != nil {
		return nil, fmt.Errorf("publish contract update %s: sign: %w", groupID, err)
	}
	payload, err := ppcrypto.MarshalDeterministic(cloned)
	if err != nil {
		return nil, fmt.Errorf("publish contract update %s: marshal: %w", groupID, err)
	}
	return gm.PublishEvent(ctx, groupID, "CONTRACT_UPDATE", payload)
}

func (gm *GroupManager) recordAuthenticatedPeer(groupID string, remotePeer peer.ID, userID string, userPubKey []byte, deviceName string) {
	if remotePeer == "" || userID == "" {
		return
	}
	gm.mu.Lock()
	defer gm.mu.Unlock()
	gm.peerUsers[remotePeer] = AuthenticatedPeer{
		PeerID:     remotePeer,
		UserID:     userID,
		UserPubKey: append([]byte(nil), userPubKey...),
		DeviceName: deviceName,
	}
	if groupID != "" {
		if gm.syncedGroupPeers[groupID] == nil {
			gm.syncedGroupPeers[groupID] = make(map[peer.ID]struct{})
		}
		gm.syncedGroupPeers[groupID][remotePeer] = struct{}{}
	}
	// Backfill user_id on any already-cached PEX entries from this peer.
	pidStr := remotePeer.String()
	for k, byPeer := range gm.pexObserved {
		if obs, ok := byPeer[pidStr]; ok && obs.UserID == "" {
			obs.UserID = userID
			byPeer[pidStr] = obs
			gm.pexObserved[k] = byPeer
		}
	}
}

func (gm *GroupManager) recordObservedPEX(ann *pbv1.PrivatePEXAnnouncement) {
	if ann == nil || ann.GroupId == "" || len(ann.InfoHashV2) == 0 || ann.Libp2PPeerId == "" {
		return
	}
	key := ann.GroupId + "|" + hex.EncodeToString(ann.InfoHashV2)
	nowUnix := gm.clock().UTC().Unix()

	gm.mu.Lock()
	defer gm.mu.Unlock()

	var userID string
	if pid, err := peer.Decode(ann.Libp2PPeerId); err == nil {
		gm.host.recordPeerSource(pid, "private_pex")
		if ap, ok := gm.peerUsers[pid]; ok {
			userID = ap.UserID
		}
	}
	if gm.pexObserved[key] == nil {
		gm.pexObserved[key] = make(map[string]ObservedPEXPeer)
	}
	gm.pexObserved[key][ann.Libp2PPeerId] = ObservedPEXPeer{
		GroupID:     ann.GroupId,
		InfoHashV2:  append([]byte(nil), ann.InfoHashV2...),
		PeerID:      ann.Libp2PPeerId,
		UserID:      userID,
		DirectAddrs: append([]string(nil), ann.DirectAddrs...),
		IsSeeder:    ann.IsSeeder,
		Timestamp:   ann.Timestamp,
		ObservedAt:  nowUnix,
	}
}

// PeerUserID resolves an authenticated libp2p PeerID string to its verified UserID.
func (gm *GroupManager) PeerUserID(peerID string) (string, bool) {
	pid, err := peer.Decode(peerID)
	if err != nil {
		return "", false
	}
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	ap, ok := gm.peerUsers[pid]
	if !ok {
		return "", false
	}
	return ap.UserID, true
}

// resolvePeerUserIDs resolves a batch of libp2p PeerID strings to their verified UserIDs
// with ONE gm.mu.RLock() acquisition, as required by the Milestone 17 connection snapshot.
// Unknown/unauthenticated peers are simply absent from the result.
func (gm *GroupManager) resolvePeerUserIDs(peerIDs []string) map[string]string {
	if len(peerIDs) == 0 {
		return nil
	}
	type requestedPeer struct {
		raw string
		pid peer.ID
	}
	requested := make([]requestedPeer, 0, len(peerIDs))
	for _, raw := range peerIDs {
		pid, err := peer.Decode(raw)
		if err != nil {
			continue
		}
		requested = append(requested, requestedPeer{raw: raw, pid: pid})
	}
	if len(requested) == 0 {
		return nil
	}
	out := make(map[string]string, len(requested))
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	for _, entry := range requested {
		if ap, ok := gm.peerUsers[entry.pid]; ok && ap.UserID != "" {
			out[entry.raw] = ap.UserID
		}
	}
	return out
}

// UserPeerIDs returns all currently connected libp2p PeerID strings authenticated for userID.
func (gm *GroupManager) UserPeerIDs(userID string) []string {
	if userID == "" {
		return nil
	}
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	var out []string
	for pid, ap := range gm.peerUsers {
		if ap.UserID != userID {
			continue
		}
		if pid == gm.host.PeerID() || gm.host.Raw().Network().Connectedness(pid) == network.Connected {
			out = append(out, pid.String())
		}
	}
	return out
}

// OnlineGroupUsers returns the deduplicated set of currently online UserIDs in groupID
// (always including the local UserID, plus every connected peer observed on the group's topic
// or authenticated via /peerpolis/sync/1.0.0 for that group).
func (gm *GroupManager) OnlineGroupUsers(_ context.Context, groupID string) ([]string, error) {
	gm.mu.RLock()
	rt := gm.runtimes[groupID]
	synced := make([]peer.ID, 0, len(gm.syncedGroupPeers[groupID]))
	for pid := range gm.syncedGroupPeers[groupID] {
		synced = append(synced, pid)
	}
	peerUsersCopy := make(map[peer.ID]AuthenticatedPeer, len(gm.peerUsers))
	for k, v := range gm.peerUsers {
		peerUsersCopy[k] = v
	}
	gm.mu.RUnlock()

	seen := map[string]struct{}{
		gm.identity.UserID(): {},
	}
	addPeer := func(pid peer.ID) {
		if pid == gm.host.PeerID() {
			return
		}
		if gm.host.Raw().Network().Connectedness(pid) != network.Connected {
			return
		}
		if ap, ok := peerUsersCopy[pid]; ok && ap.UserID != "" {
			seen[ap.UserID] = struct{}{}
		}
	}
	if rt != nil && rt.topic != nil {
		for _, pid := range rt.topic.ListPeers() {
			addPeer(pid)
		}
	}
	for _, pid := range synced {
		addPeer(pid)
	}

	out := make([]string, 0, len(seen))
	for uid := range seen {
		out = append(out, uid)
	}
	return out, nil
}

// ObservedSeeders returns fresh PrivatePEX seeder announcements for (groupID, infoHashV2)
// whose announcing peers are currently connected (or local) and within maxAge.
func (gm *GroupManager) ObservedSeeders(groupID string, infoHashV2 []byte, maxAge time.Duration) []ObservedPEXPeer {
	if groupID == "" || len(infoHashV2) == 0 {
		return nil
	}
	key := groupID + "|" + hex.EncodeToString(infoHashV2)
	nowUnix := gm.clock().UTC().Unix()

	gm.mu.RLock()
	defer gm.mu.RUnlock()

	byPeer := gm.pexObserved[key]
	if len(byPeer) == 0 {
		return nil
	}
	var out []ObservedPEXPeer
	for _, obs := range byPeer {
		if !obs.IsSeeder {
			continue
		}
		if maxAge > 0 && nowUnix-obs.ObservedAt > int64(maxAge.Seconds()) {
			continue
		}
		pid, err := peer.Decode(obs.PeerID)
		if err != nil {
			continue
		}
		if pid != gm.host.PeerID() && gm.host.Raw().Network().Connectedness(pid) != network.Connected {
			continue
		}
		if obs.UserID == "" {
			if ap, ok := gm.peerUsers[pid]; ok {
				obs.UserID = ap.UserID
			}
		}
		out = append(out, obs)
	}
	return out
}

// PublishPrivatePEX signs a PrivatePEXAnnouncement with the device NodeKey, wraps it in an
// EncryptedGroupEnvelope (XChaCha20-Poly1305), and publishes it on the group's GossipSub topic.
func (gm *GroupManager) PublishPrivatePEX(
	ctx context.Context,
	groupID string,
	infoHashV2 []byte,
	directAddrs []string,
	isSeeder bool,
) error {
	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return fmt.Errorf("publish private pex %s: %w", groupID, err)
	}
	if err := gm.ensureGroupTopic(group); err != nil {
		return fmt.Errorf("publish private pex %s: ensure topic: %w", groupID, err)
	}

	ann := &pbv1.PrivatePEXAnnouncement{
		GroupId:      groupID,
		InfoHashV2:   append([]byte(nil), infoHashV2...),
		Libp2PPeerId: gm.host.PeerID().String(),
		DirectAddrs:  append([]string(nil), directAddrs...),
		IsSeeder:     isSeeder,
		Timestamp:    gm.clock().UTC().Unix(),
	}
	if err := gm.identity.SignPrivatePEXAnnouncement(ann); err != nil {
		return fmt.Errorf("publish private pex %s: sign: %w", groupID, err)
	}
	gm.recordObservedPEX(ann)

	// GROUP_TIER_PUBLIC has no GroupSecret and relies on standard publicClient discovery.
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return nil
	}

	wire, err := EncodePrivatePEXPlaintext(ann)
	if err != nil {
		return fmt.Errorf("publish private pex %s: encode: %w", groupID, err)
	}
	env, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, wire)
	if err != nil {
		return fmt.Errorf("publish private pex %s: seal: %w", groupID, err)
	}
	envBytes, err := ppcrypto.MarshalDeterministic(env)
	if err != nil {
		return fmt.Errorf("publish private pex %s: marshal envelope: %w", groupID, err)
	}

	gm.mu.RLock()
	rt := gm.runtimes[groupID]
	gm.mu.RUnlock()
	if rt == nil || rt.topic == nil {
		return fmt.Errorf("publish private pex %s: group topic not active", groupID)
	}
	if err := rt.topic.Publish(ctx, envBytes); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("publish private pex %s: gossipsub publish: %w", groupID, err)
	}
	return nil
}

// EncodePrivatePEXPlaintext prefixes a deterministically marshaled PrivatePEXAnnouncement with
// privatePEXMagicPrefix for multiplexing inside EncryptedGroupEnvelope.Ciphertext.
func EncodePrivatePEXPlaintext(ann *pbv1.PrivatePEXAnnouncement) ([]byte, error) {
	body, err := ppcrypto.MarshalDeterministic(ann)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(privatePEXMagicPrefix)+len(body))
	out = append(out, privatePEXMagicPrefix...)
	out = append(out, body...)
	return out, nil
}

// DecodePrivatePEXPlaintext decodes and cryptographically verifies a PrivatePEXAnnouncement
// from plaintext previously encoded with EncodePrivatePEXPlaintext.
func DecodePrivatePEXPlaintext(plaintext []byte) (*pbv1.PrivatePEXAnnouncement, error) {
	if !bytes.HasPrefix(plaintext, privatePEXMagicPrefix) {
		return nil, errors.New("decode private pex: missing magic prefix")
	}
	var ann pbv1.PrivatePEXAnnouncement
	if err := proto.Unmarshal(plaintext[len(privatePEXMagicPrefix):], &ann); err != nil {
		return nil, fmt.Errorf("decode private pex: unmarshal: %w", err)
	}
	pid, err := peer.Decode(ann.Libp2PPeerId)
	if err != nil {
		return nil, fmt.Errorf("decode private pex: invalid libp2p_peer_id %q: %w", ann.Libp2PPeerId, err)
	}
	pub, err := pid.ExtractPublicKey()
	if err != nil {
		return nil, fmt.Errorf("decode private pex: extract pubkey from peer_id: %w", err)
	}
	if pub.Type() != libp2pcrypto.Ed25519 {
		return nil, fmt.Errorf("decode private pex: unsupported peer key type %s", pub.Type().String())
	}
	rawPub, err := pub.Raw()
	if err != nil {
		return nil, fmt.Errorf("decode private pex: raw pubkey: %w", err)
	}
	if err := ppcrypto.VerifyPrivatePEXAnnouncement(ed25519.PublicKey(rawPub), &ann); err != nil {
		return nil, err
	}
	return &ann, nil
}

// GetGroupAndContract returns the persisted group record and its active GroupContract (nil if none yet).
func (gm *GroupManager) GetGroupAndContract(ctx context.Context, groupID string) (*storage.GroupRecord, *pbv1.GroupContract, error) {
	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, nil, err
	}
	c, err := gm.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return nil, nil, err
	}
	return group, c, nil
}

// IngestEnvelope decrypts, authenticates, verifies, and persists an inbound EncryptedGroupEnvelope.
// Tampered envelopes, wrong key_epoch values, or invalid signatures are strictly rejected.
func (gm *GroupManager) IngestEnvelope(ctx context.Context, expectedGroupID string, env *pbv1.EncryptedGroupEnvelope, fromPeer peer.ID) (*pbv1.GroupEvent, error) {
	if env == nil {
		return nil, errors.New("ingest envelope: nil envelope")
	}
	if expectedGroupID != "" && env.GroupId != expectedGroupID {
		return nil, fmt.Errorf("ingest envelope: group_id mismatch (got %q, want %q)", env.GroupId, expectedGroupID)
	}

	group, err := gm.repo.GetGroup(ctx, env.GroupId)
	if err != nil {
		return nil, fmt.Errorf("ingest envelope %s: load group: %w", env.GroupId, err)
	}
	if env.KeyEpoch != group.KeyEpoch {
		return nil, fmt.Errorf("ingest envelope %s: key_epoch mismatch (got %d, want %d)", group.GroupID, env.KeyEpoch, group.KeyEpoch)
	}

	plaintext, err := ppcrypto.OpenGroupEnvelope(env, group.GroupSecret)
	if err != nil {
		return nil, fmt.Errorf("ingest envelope %s: %w", group.GroupID, err)
	}

	// Demultiplex encrypted PrivatePEXAnnouncement messages riding on the group's GossipSub topic.
	if bytes.HasPrefix(plaintext, privatePEXMagicPrefix) {
		ann, perr := DecodePrivatePEXPlaintext(plaintext)
		if perr != nil {
			return nil, fmt.Errorf("ingest private pex %s: %w", group.GroupID, perr)
		}
		if gm.IsPeerRevoked(ctx, ann.Libp2PPeerId) {
			return nil, fmt.Errorf("ingest private pex %s: %w", group.GroupID, identity.ErrDeviceRevoked)
		}
		if ann.GroupId != group.GroupID {
			return nil, fmt.Errorf("ingest private pex: group_id mismatch (got %q, want %q)", ann.GroupId, group.GroupID)
		}
		if fromPeer != "" && ann.Libp2PPeerId != fromPeer.String() {
			return nil, fmt.Errorf("ingest private pex: peer_id mismatch (payload %q, sender %q)", ann.Libp2PPeerId, fromPeer.String())
		}
		nowUnix := gm.clock().UTC().Unix()
		if ann.Timestamp > 0 {
			diff := nowUnix - ann.Timestamp
			if diff < 0 {
				diff = -diff
			}
			if time.Duration(diff)*time.Second > maxPrivatePEXClockSkew {
				return nil, fmt.Errorf("ingest private pex %s: stale announcement timestamp", group.GroupID)
			}
		}
		gm.recordObservedPEX(ann)
		gm.mu.RLock()
		handler := gm.pexHandler
		gm.mu.RUnlock()
		if handler != nil {
			handler(ctx, ann)
		}
		return nil, nil
	}

	var ev pbv1.GroupEvent
	if err := proto.Unmarshal(plaintext, &ev); err != nil {
		return nil, fmt.Errorf("ingest envelope %s: unmarshal group event: %w", group.GroupID, err)
	}

	inserted, rot, err := gm.validateAndPersistEvent(ctx, group, &ev)
	if err != nil {
		return nil, err
	}

	// If any parent referenced by this GossipSub event is missing locally, pull missing ancestors via DAG sync
	// BEFORE applying a key rotation epoch switch so older-epoch parents are still fetchable.
	if inserted && fromPeer != "" && fromPeer != gm.host.PeerID() && rot == nil {
		missingParent := false
		for _, pid := range ev.ParentEventIds {
			has, herr := gm.repo.HasGroupEvent(ctx, group.GroupID, pid)
			if herr == nil && !has {
				missingParent = true
				break
			}
		}
		if missingParent {
			gm.triggerAsyncSync(group.GroupID, fromPeer)
		}
	}

	if inserted && rot != nil {
		if aerr := gm.applyInboundKeyRotation(ctx, rot); aerr != nil {
			gm.logger.Warn("gossipsub: apply inbound key rotation failed", "group_id", group.GroupID, "err", aerr)
		}
	}

	return &ev, nil
}

func (gm *GroupManager) validateAndPersistEvent(ctx context.Context, group *storage.GroupRecord, ev *pbv1.GroupEvent) (bool, *pbv1.GroupKeyRotationPayload, error) {
	if ev == nil {
		return false, nil, errors.New("validate event: nil event")
	}
	if ev.GroupId != group.GroupID {
		return false, nil, fmt.Errorf("validate event: group_id mismatch (got %q, want %q)", ev.GroupId, group.GroupID)
	}
	if ev.KeyEpoch != group.KeyEpoch {
		return false, nil, fmt.Errorf("validate event: key_epoch mismatch (got %d, want %d)", ev.KeyEpoch, group.KeyEpoch)
	}
	if ev.EventType == "" {
		return false, nil, errors.New("validate event: empty event_type")
	}
	if err := ppcrypto.VerifyGroupEvent(ev); err != nil {
		return false, nil, fmt.Errorf("validate event: %w", err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if !bytes.Equal(ev.AuthorUserKey, gm.identity.UserPublicKey()) {
			return false, nil, errors.New("validate event: tier 0 event author does not match local user_pub_key")
		}
	}

	authorUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(ev.AuthorUserKey))
	if err != nil {
		return false, nil, fmt.Errorf("validate event: derive author user_id: %w", err)
	}

	inserted, parsedRelease, parsedRev, parsedRot, relHook, evHook, err := gm.validateAndPersistEventLocked(ctx, group, ev, authorUserID)
	if err != nil {
		return false, nil, err
	}
	if inserted {
		if parsedRev != nil {
			gm.disconnectRevokedNodePub(parsedRev.RevokedNodePubKey)
		}
		if parsedRelease != nil && relHook != nil {
			relHook(ctx, group.GroupID, proto.Clone(parsedRelease).(*pbv1.ChannelReleaseEvent))
		}
		if evHook != nil {
			evHook(ctx, group.GroupID, proto.Clone(ev).(*pbv1.GroupEvent))
		}
		gm.notifySubscribers(group.GroupID, ev)
	}
	return inserted, parsedRot, nil
}

func (gm *GroupManager) validateAndPersistEventLocked(
	ctx context.Context,
	group *storage.GroupRecord,
	ev *pbv1.GroupEvent,
	authorUserID string,
) (bool, *pbv1.ChannelReleaseEvent, *pbv1.DeviceRevocationEvent, *pbv1.GroupKeyRotationPayload, ChannelReleaseHook, GroupEventHook, error) {
	gm.eventMu.Lock()
	defer gm.eventMu.Unlock()

	// Idempotent fast-path: ev.EventId and its signature have already been cryptographically
	// verified above, so an already-persisted event_id is guaranteed bit-for-bit identical.
	alreadyExists, herr := gm.repo.HasGroupEvent(ctx, group.GroupID, ev.EventId)
	if herr != nil {
		return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: check existing event: %w", herr)
	}
	if alreadyExists {
		return false, nil, nil, nil, nil, nil, nil
	}

	// Enforce device revocation tombstones: reject any newly arriving event authored by a revoked device.
	if ev.AuthorDeviceId != "" {
		if rev, rerr := gm.repo.IsDeviceRevoked(ctx, ev.AuthorDeviceId); rerr != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: check device revocation: %w", rerr)
		} else if rev {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: author_device_id %s: %w", ev.AuthorDeviceId, identity.ErrDeviceRevoked)
		}
	}
	if ev.AuthorDeviceCert != nil {
		if devID, derr := ppcrypto.EffectiveDeviceID(ev.AuthorDeviceCert); derr == nil {
			if rev, rerr := gm.repo.IsDeviceRevoked(ctx, devID); rerr == nil && rev {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: cert device_id %s: %w", devID, identity.ErrDeviceRevoked)
			}
		}
		if rev, rerr := gm.repo.IsDevicePubKeyRevoked(ctx, ev.AuthorDeviceCert.NodePubKey); rerr == nil && rev {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: cert node_pub_key: %w", identity.ErrDeviceRevoked)
		}
		if rev, rerr := gm.repo.IsDevicePubKeyRevoked(ctx, ppcrypto.EffectiveDevicePubKey(ev.AuthorDeviceCert)); rerr == nil && rev {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate event: cert device_pub_key: %w", identity.ErrDeviceRevoked)
		}
	}

	// Pre-persistence domain validation for CONTRACT_UPDATE, MANIFEST_PUBLISH, MANIFEST_REVOKE,
	// CHANNEL_UPSERT, CHANNEL_RELEASE, DEVICE_REVOKE, and KEY_ROTATION events.
	var (
		parsedContract   *pbv1.GroupContract
		parsedManifest   *pbv1.ContentManifest
		revokedManifest  string
		parsedChannel    *pbv1.Channel
		upsertChannel    bool
		parsedRelease    *pbv1.ChannelReleaseEvent
		releaseExpiresAt int64
		parsedRevocation *pbv1.DeviceRevocationEvent
		parsedRotation   *pbv1.GroupKeyRotationPayload
	)
	switch ev.EventType {
	case "CONTRACT_UPDATE":
		var c pbv1.GroupContract
		if err := proto.Unmarshal(ev.Payload, &c); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate contract update: unmarshal: %w", err)
		}
		if c.GroupId != group.GroupID {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate contract update: group_id mismatch (got %q, want %q)", c.GroupId, group.GroupID)
		}
		if err := ppcrypto.VerifyGroupContract(ed25519.PublicKey(ev.AuthorUserKey), &c); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate contract update: %w", err)
		}
		if err := contract.ValidateContractVisibility(group.Tier, &c); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate contract update: %w", err)
		}
		parsedContract = &c

	case "MANIFEST_PUBLISH":
		var m pbv1.ContentManifest
		if err := proto.Unmarshal(ev.Payload, &m); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest publish: unmarshal: %w", err)
		}
		if err := ppcrypto.VerifyContentManifest(&m); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest publish: %w", err)
		}
		if !bytes.Equal(m.OwnerUserKey, ev.AuthorUserKey) {
			return false, nil, nil, nil, nil, nil, errors.New("validate manifest publish: manifest owner_user_key does not match event author")
		}
		activeContract, cerr := gm.repo.GetActiveGroupContract(ctx, group.GroupID)
		if cerr != nil && !errors.Is(cerr, storage.ErrNotFound) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest publish: load active contract: %w", cerr)
		}
		vis := m.SwarmVisibility
		if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			var rerr error
			vis, rerr = contract.ResolveSwarmVisibility(group.Tier, activeContract, vis)
			if rerr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest publish: %w", rerr)
			}
			m.SwarmVisibility = vis
		} else if err := contract.ValidateSwarmVisibility(group.Tier, activeContract, vis); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest publish: %w", err)
		}
		parsedManifest = &m

	case "MANIFEST_REVOKE":
		manifestID := strings.TrimSpace(string(ev.Payload))
		if manifestID == "" {
			return false, nil, nil, nil, nil, nil, errors.New("validate manifest revoke: empty manifest_id")
		}
		ownerID, oerr := gm.repo.GetManifestOwner(ctx, group.GroupID, manifestID)
		if oerr != nil && !errors.Is(oerr, storage.ErrNotFound) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest revoke: lookup owner: %w", oerr)
		}
		if oerr == nil && ownerID != authorUserID {
			isAdmin, aerr := gm.isGroupAdmin(ctx, group.GroupID, authorUserID)
			if aerr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate manifest revoke: check admin role: %w", aerr)
			}
			if !isAdmin {
				return false, nil, nil, nil, nil, nil, errors.New("validate manifest revoke: author is neither manifest owner nor group admin")
			}
		}
		revokedManifest = manifestID

	case "CHANNEL_UPSERT":
		var ch pbv1.Channel
		if err := proto.Unmarshal(ev.Payload, &ch); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: unmarshal: %w", err)
		}
		if !containsString(ch.BoundGroupIds, group.GroupID) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: group %s not listed in channel bound_group_ids", group.GroupID)
		}
		if err := ppcrypto.VerifyChannel(ed25519.PublicKey(ev.AuthorUserKey), &ch); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: %w", err)
		}

		existing, gerr := gm.repo.GetChannel(ctx, ch.ChannelId)
		if gerr != nil && !errors.Is(gerr, storage.ErrNotFound) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: load existing channel: %w", gerr)
		}
		if existing == nil {
			if !ppcrypto.HasMaintainerKey(ch.MaintainerPubKeys, ev.AuthorUserKey) {
				return false, nil, nil, nil, nil, nil, errors.New("validate channel upsert: creator must be listed in maintainer_pub_keys")
			}
			upsertChannel = true
		} else {
			if !ppcrypto.HasMaintainerKey(existing.Channel.MaintainerPubKeys, ev.AuthorUserKey) {
				return false, nil, nil, nil, nil, nil, errors.New("validate channel upsert: author is not an active maintainer of channel")
			}
			switch {
			case ch.Version < existing.Channel.Version:
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: stale channel version %d (active %d)", ch.Version, existing.Channel.Version)
			case ch.Version == existing.Channel.Version:
				newRaw, merr := ppcrypto.MarshalDeterministic(&ch)
				if merr != nil {
					return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: marshal candidate: %w", merr)
				}
				oldRaw, merr := ppcrypto.MarshalDeterministic(existing.Channel)
				if merr != nil {
					return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: marshal active: %w", merr)
				}
				if !bytes.Equal(newRaw, oldRaw) {
					return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel upsert: conflicting channel payload at version %d", ch.Version)
				}
				// Idempotent replay across another bound group: sync channel_groups binding.
				upsertChannel = true
			default:
				upsertChannel = true
			}
		}
		parsedChannel = &ch

	case "CHANNEL_RELEASE":
		var rel pbv1.ChannelReleaseEvent
		if err := proto.Unmarshal(ev.Payload, &rel); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: unmarshal: %w", err)
		}
		chRec, gerr := gm.repo.GetChannel(ctx, rel.ChannelId)
		if gerr != nil {
			if errors.Is(gerr, storage.ErrNotFound) {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: unknown channel %s", rel.ChannelId)
			}
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: load channel: %w", gerr)
		}
		if !containsString(chRec.Channel.BoundGroupIds, group.GroupID) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: group %s not bound to channel %s", group.GroupID, rel.ChannelId)
		}
		if !bytes.Equal(ev.AuthorUserKey, rel.MaintainerPubKey) {
			return false, nil, nil, nil, nil, nil, errors.New("validate channel release: event author_user_key does not match maintainer_pub_key")
		}
		if err := ppcrypto.VerifyChannelRelease(&rel, chRec.Channel); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: %w", err)
		}

		// Monotonic sequence_number check (while allowing idempotent identical release_id across bound groups).
		existingRel, rerr := gm.repo.GetChannelRelease(ctx, rel.ReleaseId)
		if rerr != nil && !errors.Is(rerr, storage.ErrNotFound) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: check existing release: %w", rerr)
		}
		if existingRel == nil {
			maxSeq, merr := gm.repo.MaxChannelSequence(ctx, rel.ChannelId)
			if merr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: load max sequence: %w", merr)
			}
			if rel.SequenceNumber <= maxSeq {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: non-monotonic sequence_number %d (latest %d)", rel.SequenceNumber, maxSeq)
			}
		} else {
			newRaw, merr := ppcrypto.MarshalDeterministic(&rel)
			if merr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: marshal candidate: %w", merr)
			}
			oldRaw, merr := ppcrypto.MarshalDeterministic(existingRel.Release)
			if merr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: marshal existing: %w", merr)
			}
			if !bytes.Equal(newRaw, oldRaw) {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: conflicting release payload for release_id %s", rel.ReleaseId)
			}
		}

		// Enforce SwarmVisibility governance lock across the current group AND all locally joined bound groups.
		activeContract, cerr := gm.repo.GetActiveGroupContract(ctx, group.GroupID)
		if cerr != nil && !errors.Is(cerr, storage.ErrNotFound) {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: load active contract: %w", cerr)
		}
		if err := contract.ValidateSwarmVisibility(group.Tier, activeContract, rel.Manifest.SwarmVisibility); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: group %s visibility rejected: %w", group.GroupID, err)
		}
		for _, boundGID := range chRec.Channel.BoundGroupIds {
			if boundGID == group.GroupID {
				continue
			}
			bg, bc, berr := gm.GetGroupAndContract(ctx, boundGID)
			if errors.Is(berr, storage.ErrNotFound) {
				continue
			}
			if berr != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: load bound group %s: %w", boundGID, berr)
			}
			if err := contract.ValidateSwarmVisibility(bg.Tier, bc, rel.Manifest.SwarmVisibility); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("validate channel release: bound group %s visibility rejected: %w", boundGID, err)
			}
		}

		if activeContract != nil && activeContract.DefaultRetentionSeconds > 0 && rel.PublishedAt > 0 {
			releaseExpiresAt = rel.PublishedAt + int64(activeContract.DefaultRetentionSeconds)
		}
		parsedRelease = &rel

	case identity.GroupEventTypeDeviceRevoke:
		var rev pbv1.DeviceRevocationEvent
		if err := proto.Unmarshal(ev.Payload, &rev); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate device revoke: unmarshal: %w", err)
		}
		if err := identity.VerifyDeviceRevocationEvent(&rev); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate device revoke: %w", err)
		}
		if !bytes.Equal(rev.UserPubKey, ev.AuthorUserKey) {
			return false, nil, nil, nil, nil, nil, errors.New("validate device revoke: revocation user_pub_key does not match event author")
		}
		parsedRevocation = &rev

	case identity.GroupEventTypeKeyRotation:
		var rot pbv1.GroupKeyRotationPayload
		if err := proto.Unmarshal(ev.Payload, &rot); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate key rotation: unmarshal: %w", err)
		}
		if rot.GroupId != group.GroupID {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate key rotation: group_id mismatch (got %q, want %q)", rot.GroupId, group.GroupID)
		}
		if rot.NewKeyEpoch <= group.KeyEpoch {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate key rotation: non-monotonic epoch %d (current %d)", rot.NewKeyEpoch, group.KeyEpoch)
		}
		isAdmin, aerr := gm.isGroupAdmin(ctx, group.GroupID, authorUserID)
		if aerr != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("validate key rotation: check admin role: %w", aerr)
		}
		if !isAdmin {
			return false, nil, nil, nil, nil, nil, errors.New("validate key rotation: author is not a group admin")
		}
		parsedRotation = &rot
	}

	inserted, err := gm.repo.InsertGroupEvent(ctx, ev, authorUserID)
	if err != nil {
		return false, nil, nil, nil, nil, nil, err
	}
	if !inserted {
		return false, nil, nil, nil, nil, nil, nil
	}

	gm.mu.RLock()
	catIdx := gm.catalogIndexer
	relHook := gm.channelReleaseHook
	evHook := gm.eventHook
	gm.mu.RUnlock()

	if parsedContract != nil {
		if err := gm.repo.UpsertGroupContract(ctx, parsedContract); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("project contract update %s: %w", ev.EventId, err)
		}
	}
	if parsedManifest != nil {
		if catIdx != nil {
			if err := catIdx.IndexManifest(ctx, group.GroupID, parsedManifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("project manifest publish %s: %w", ev.EventId, err)
			}
		} else {
			if err := gm.repo.IndexManifestFiles(ctx, group.GroupID, authorUserID, parsedManifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("project manifest publish %s: %w", ev.EventId, err)
			}
		}
	}
	if revokedManifest != "" {
		if catIdx != nil {
			if err := catIdx.RemoveManifest(ctx, group.GroupID, revokedManifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("project manifest revoke %s: %w", ev.EventId, err)
			}
		} else {
			if err := gm.repo.DeleteManifestFiles(ctx, group.GroupID, revokedManifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("project manifest revoke %s: %w", ev.EventId, err)
			}
		}
	}
	if parsedChannel != nil && upsertChannel {
		if err := gm.repo.UpsertChannel(ctx, parsedChannel); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("project channel upsert %s: %w", ev.EventId, err)
		}
	}
	if parsedRelease != nil {
		if _, err := gm.repo.InsertChannelRelease(ctx, group.GroupID, parsedRelease, releaseExpiresAt); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("project channel release %s: %w", ev.EventId, err)
		}
		if catIdx != nil {
			if err := catIdx.IndexManifest(ctx, group.GroupID, parsedRelease.Manifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("index channel release %s: %w", ev.EventId, err)
			}
		} else {
			if err := gm.repo.IndexManifestFiles(ctx, group.GroupID, authorUserID, parsedRelease.Manifest); err != nil {
				return false, nil, nil, nil, nil, nil, fmt.Errorf("index channel release %s: %w", ev.EventId, err)
			}
		}
	}
	if parsedRevocation != nil {
		if err := gm.repo.MarkDeviceRevoked(ctx, parsedRevocation); err != nil {
			return false, nil, nil, nil, nil, nil, fmt.Errorf("project device revoke %s: %w", ev.EventId, err)
		}
	}
	return true, parsedRelease, parsedRevocation, parsedRotation, relHook, evHook, nil
}

func (gm *GroupManager) isGroupAdmin(ctx context.Context, groupID, userID string) (bool, error) {
	m, err := gm.repo.GetGroupMember(ctx, groupID, userID)
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return m.Role == pbv1.GroupRole_GROUP_ROLE_ADMIN, nil
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

// SubscribeEvents returns a channel receiving newly persisted GroupEvents for groupID
// until ctx is canceled or the GroupManager closes.
func (gm *GroupManager) SubscribeEvents(ctx context.Context, groupID string) (<-chan *pbv1.GroupEvent, error) {
	if _, err := gm.repo.GetGroup(ctx, groupID); err != nil {
		return nil, fmt.Errorf("subscribe events %s: %w", groupID, err)
	}
	ch := make(chan *pbv1.GroupEvent, 64)
	gm.mu.Lock()
	gm.subscribers[groupID] = append(gm.subscribers[groupID], ch)
	gm.mu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
		case <-gm.ctx.Done():
		}
		gm.mu.Lock()
		defer gm.mu.Unlock()
		subs := gm.subscribers[groupID]
		for i, c := range subs {
			if c == ch {
				gm.subscribers[groupID] = append(subs[:i], subs[i+1:]...)
				close(ch)
				break
			}
		}
	}()

	return ch, nil
}

func (gm *GroupManager) notifySubscribers(groupID string, ev *pbv1.GroupEvent) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	for _, ch := range gm.subscribers[groupID] {
		cloned := proto.Clone(ev).(*pbv1.GroupEvent)
		select {
		case ch <- cloned:
		default:
			gm.logger.Debug("dropping event for slow subscriber", "group_id", groupID, "event_id", ev.EventId)
		}
	}
	for _, ch := range gm.subscribers["*"] {
		cloned := proto.Clone(ev).(*pbv1.GroupEvent)
		select {
		case ch <- cloned:
		default:
			gm.logger.Debug("dropping event for slow wildcard subscriber", "group_id", groupID, "event_id", ev.EventId)
		}
	}
}

// ActiveGroupPeers returns libp2p PeerIDs currently observed on the group's GossipSub topic.
func (gm *GroupManager) ActiveGroupPeers(_ context.Context, groupID string) ([]string, error) {
	gm.mu.RLock()
	rt := gm.runtimes[groupID]
	gm.mu.RUnlock()
	if rt == nil || rt.topic == nil {
		return nil, nil
	}
	peers := rt.topic.ListPeers()
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		out = append(out, p.String())
	}
	return out, nil
}

// ActiveTopicName returns the current GossipSub topic name (/peerpolis/group/<hex(RendezvousKey)>) for groupID.
func (gm *GroupManager) ActiveTopicName(groupID string) (string, bool) {
	gm.mu.RLock()
	defer gm.mu.RUnlock()
	rt, ok := gm.runtimes[groupID]
	if !ok {
		return "", false
	}
	return rt.topicName, true
}

// GroupMemberDetails enriches a persisted GroupMemberRecord with peer identity and online status.
type GroupMemberDetails struct {
	UserID           string
	UserPubKey       []byte
	DisplayName      string
	Role             pbv1.GroupRole
	ContractAccepted bool
	JoinedAt         int64
	Online           bool
}

// GetGroup returns the GroupSummary and active GroupContract for groupID.
func (gm *GroupManager) GetGroup(ctx context.Context, groupID string) (*pbv1.GroupSummary, *pbv1.GroupContract, error) {
	g, c, err := gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, nil, err
	}
	sum, err := gm.groupSummaryFromRecord(ctx, g)
	if err != nil {
		return nil, nil, err
	}
	return sum, c, nil
}

// ListGroupMembers returns all members of groupID enriched with peers metadata and online status.
func (gm *GroupManager) ListGroupMembers(ctx context.Context, groupID string) ([]GroupMemberDetails, error) {
	if _, err := gm.repo.GetGroup(ctx, groupID); err != nil {
		return nil, fmt.Errorf("list group members %s: %w", groupID, err)
	}
	members, err := gm.repo.ListGroupMembers(ctx, groupID)
	if err != nil {
		return nil, err
	}
	onlineUsers, _ := gm.OnlineGroupUsers(ctx, groupID)
	onlineSet := make(map[string]struct{}, len(onlineUsers))
	for _, uid := range onlineUsers {
		onlineSet[uid] = struct{}{}
	}

	out := make([]GroupMemberDetails, 0, len(members))
	for _, m := range members {
		detail := GroupMemberDetails{
			UserID:           m.UserID,
			Role:             m.Role,
			ContractAccepted: m.ContractAccepted,
			JoinedAt:         m.JoinedAt,
		}
		if _, ok := onlineSet[m.UserID]; ok {
			detail.Online = true
		}
		if p, perr := gm.repo.GetPeer(ctx, m.UserID); perr == nil {
			detail.UserPubKey = append([]byte(nil), p.UserPubKey...)
			detail.DisplayName = p.DisplayName
		}
		out = append(out, detail)
	}
	return out, nil
}

// RotateGroupKey generates a fresh GroupSecret at (key_epoch + 1), optionally expels revokedUserID,
// seals pairwise X25519 ECDH key-rotation envelopes for every remaining authorized member and active
// non-revoked device, publishes KEY_ROTATION to connected peers at the old epoch, updates SQLite,
// and switches the group's encrypted GossipSub topic to the new epoch key.
func (gm *GroupManager) RotateGroupKey(ctx context.Context, groupID string, revokedUserID string) (uint64, int, error) {
	return gm.rotateGroupKeyInternal(ctx, groupID, revokedUserID, "")
}

func (gm *GroupManager) rotateGroupKeyInternal(ctx context.Context, groupID string, revokedUserID string, revokedDeviceID string) (uint64, int, error) {
	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return 0, 0, errors.New("rotate group key: cannot rotate deterministic Tier 0 self-group secret")
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return 0, 0, errors.New("rotate group key: public group does not use a symmetric group secret")
	}
	isAdmin, err := gm.isGroupAdmin(ctx, groupID, gm.identity.UserID())
	if err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: check admin role: %w", groupID, err)
	}
	if !isAdmin {
		return 0, 0, errors.New("rotate group key: local user is not a group admin")
	}
	if revokedUserID == gm.identity.UserID() {
		return 0, 0, errors.New("rotate group key: cannot revoke own admin identity")
	}

	newEpoch := group.KeyEpoch + 1
	newSecret, err := ppcrypto.GenerateGroupSecret()
	if err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: %w", groupID, err)
	}

	members, err := gm.repo.ListGroupMembers(ctx, groupID)
	if err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: list members: %w", groupID, err)
	}

	var recipients []*pbv1.KeyRotationRecipient
	sealedMemberCount := 0
	for _, m := range members {
		if m.UserID == revokedUserID || m.UserID == gm.identity.UserID() {
			continue
		}
		peerRec, perr := gm.repo.GetPeer(ctx, m.UserID)
		if perr != nil || len(peerRec.UserPubKey) != ed25519.PublicKeySize {
			continue
		}
		x25519Pub, cerr := ppcrypto.Ed25519PublicToX25519(ed25519.PublicKey(peerRec.UserPubKey))
		if cerr != nil {
			return 0, 0, fmt.Errorf("rotate group key %s: derive x25519 key for %s: %w", groupID, m.UserID, cerr)
		}
		env, serr := ppcrypto.SealKeyRotationEnvelope(groupID, newEpoch, x25519Pub, newSecret)
		if serr != nil {
			return 0, 0, fmt.Errorf("rotate group key %s: seal envelope for %s: %w", groupID, m.UserID, serr)
		}
		recipients = append(recipients, &pbv1.KeyRotationRecipient{
			RecipientId:     m.UserID,
			EphemeralPubKey: env.EphemeralPubKey,
			Nonce:           env.Nonce,
			Ciphertext:      env.Ciphertext,
		})
		sealedMemberCount++
	}

	// Also seal envelopes for our own remaining active (non-revoked) linked devices so they advance cleanly.
	if ownDevices, derr := gm.repo.ListDevices(ctx, gm.identity.UserID(), false); derr == nil {
		localDevID := gm.identity.DeviceID()
		for _, d := range ownDevices {
			if d.DeviceID == localDevID || d.DeviceID == revokedDeviceID || d.Status != storage.DeviceStatusActive {
				continue
			}
			if len(d.NodePubKey) != ed25519.PublicKeySize {
				continue
			}
			x25519Pub, cerr := ppcrypto.Ed25519PublicToX25519(ed25519.PublicKey(d.NodePubKey))
			if cerr != nil {
				continue
			}
			env, serr := ppcrypto.SealKeyRotationEnvelope(groupID, newEpoch, x25519Pub, newSecret)
			if serr != nil {
				continue
			}
			recipients = append(recipients, &pbv1.KeyRotationRecipient{
				RecipientId:     d.DeviceID,
				EphemeralPubKey: env.EphemeralPubKey,
				Nonce:           env.Nonce,
				Ciphertext:      env.Ciphertext,
			})
		}
	}

	// Broadcast KEY_ROTATION at the old epoch and push via DAG sync to connected non-revoked peers
	// before advancing local SQLite & GossipSub topic to newEpoch.
	rotPayload, merr := ppcrypto.MarshalDeterministic(&pbv1.GroupKeyRotationPayload{
		GroupId:         groupID,
		NewKeyEpoch:     newEpoch,
		RevokedUserId:   revokedUserID,
		RevokedDeviceId: revokedDeviceID,
		Recipients:      recipients,
	})
	if merr == nil {
		if _, perr := gm.PublishEvent(ctx, groupID, identity.GroupEventTypeKeyRotation, rotPayload); perr != nil {
			gm.logger.Warn("rotate group key: publish key rotation event failed", "group_id", groupID, "err", perr)
		} else {
			gm.pushSyncToGroupPeers(ctx, groupID, revokedUserID, revokedDeviceID)
		}
	}

	if err := gm.repo.RotateGroupKey(ctx, groupID, newEpoch, newSecret, revokedUserID); err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: persist: %w", groupID, err)
	}
	updated, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: reload: %w", groupID, err)
	}
	if err := gm.ensureGroupTopic(updated); err != nil {
		return 0, 0, fmt.Errorf("rotate group key %s: rejoin topic: %w", groupID, err)
	}
	return newEpoch, sealedMemberCount, nil
}

// PropagateDeviceRevocation disconnects the revoked device, broadcasts a signed DEVICE_REVOKE
// event across Tier 0 and all joined private/dyadic groups, and automatically rotates keys
// on affected non-Self/non-Public groups where the local user is an Admin.
func (gm *GroupManager) PropagateDeviceRevocation(ctx context.Context, rev *pbv1.DeviceRevocationEvent) (uint32, uint32, error) {
	if rev == nil {
		return 0, 0, errors.New("propagate device revocation: nil event")
	}
	gm.disconnectRevokedNodePub(rev.RevokedNodePubKey)

	payload, err := ppcrypto.MarshalDeterministic(rev)
	if err != nil {
		return 0, 0, fmt.Errorf("propagate device revocation: marshal: %w", err)
	}

	groups, err := gm.repo.ListGroups(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("propagate device revocation: list groups: %w", err)
	}

	var notified, rotated uint32
	for _, g := range groups {
		if g.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
			continue
		}
		if _, perr := gm.PublishEvent(ctx, g.GroupID, identity.GroupEventTypeDeviceRevoke, payload); perr != nil {
			gm.logger.Warn("propagate device revocation: publish failed", "group_id", g.GroupID, "err", perr)
			continue
		}
		notified++

		if g.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
			gm.pushSyncToGroupPeers(ctx, g.GroupID, "", rev.RevokedDeviceId)
			continue
		}

		if isAdmin, aerr := gm.isGroupAdmin(ctx, g.GroupID, gm.identity.UserID()); aerr == nil && isAdmin {
			if _, _, rerr := gm.rotateGroupKeyInternal(ctx, g.GroupID, "", rev.RevokedDeviceId); rerr != nil {
				gm.logger.Warn("propagate device revocation: auto rotate group key failed", "group_id", g.GroupID, "err", rerr)
			} else {
				rotated++
			}
		} else {
			gm.pushSyncToGroupPeers(ctx, g.GroupID, "", rev.RevokedDeviceId)
		}
	}
	return notified, rotated, nil
}

func (gm *GroupManager) pushSyncToGroupPeers(ctx context.Context, groupID, revokedUserID, revokedDeviceID string) {
	gm.mu.RLock()
	rt := gm.runtimes[groupID]
	peerSet := make(map[peer.ID]struct{})
	for pid := range gm.syncedGroupPeers[groupID] {
		peerSet[pid] = struct{}{}
	}
	if rt != nil && rt.topic != nil {
		for _, pid := range rt.topic.ListPeers() {
			peerSet[pid] = struct{}{}
		}
	}
	peerUsersCopy := make(map[peer.ID]AuthenticatedPeer, len(gm.peerUsers))
	for k, v := range gm.peerUsers {
		peerUsersCopy[k] = v
	}
	gm.mu.RUnlock()

	for pid := range peerSet {
		if pid == "" || pid == gm.host.PeerID() {
			continue
		}
		if gm.host.Raw().Network().Connectedness(pid) != network.Connected {
			continue
		}
		if revokedUserID != "" {
			if ap, ok := peerUsersCopy[pid]; ok && ap.UserID == revokedUserID {
				continue
			}
		}
		if revokedDeviceID != "" || gm.IsPeerRevoked(ctx, pid.String()) {
			if devID, ok := peerIDToDeviceID(pid); ok && devID == revokedDeviceID {
				continue
			}
			if gm.IsPeerRevoked(ctx, pid.String()) {
				continue
			}
		}
		syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if err := gm.SyncGroupWithPeer(syncCtx, groupID, pid); err != nil {
			gm.logger.Debug("push sync to group peer did not complete", "group_id", groupID, "peer_id", pid.String(), "err", err)
		}
		cancel()
	}
}

func (gm *GroupManager) applyInboundKeyRotation(ctx context.Context, rot *pbv1.GroupKeyRotationPayload) error {
	if rot == nil || rot.GroupId == "" {
		return nil
	}
	if rot.RevokedUserId != "" && rot.RevokedUserId == gm.identity.UserID() {
		return nil
	}
	if rot.RevokedDeviceId != "" && rot.RevokedDeviceId == gm.identity.DeviceID() {
		return nil
	}
	curGroup, err := gm.repo.GetGroup(ctx, rot.GroupId)
	if err != nil || curGroup.KeyEpoch >= rot.NewKeyEpoch {
		return nil
	}

	localUserID := gm.identity.UserID()
	localDeviceID := gm.identity.DeviceID()

	var decryptedSecret []byte
	for _, rec := range rot.Recipients {
		env := &ppcrypto.KeyRotationEnvelope{
			GroupID:         rot.GroupId,
			KeyEpoch:        rot.NewKeyEpoch,
			EphemeralPubKey: rec.EphemeralPubKey,
			Nonce:           rec.Nonce,
			Ciphertext:      rec.Ciphertext,
		}
		if rec.RecipientId == localUserID && gm.identity.HasRootKey() {
			if userPriv, uerr := gm.identity.UserPrivateKey(); uerr == nil {
				if xPriv, xerr := ppcrypto.Ed25519PrivateToX25519(userPriv); xerr == nil {
					if sec, oerr := ppcrypto.OpenKeyRotationEnvelope(xPriv, env); oerr == nil {
						decryptedSecret = sec
						break
					}
				}
			}
		}
		if rec.RecipientId == localDeviceID {
			if xPriv, xerr := ppcrypto.Ed25519PrivateToX25519(gm.identity.NodePrivateKey()); xerr == nil {
				if sec, oerr := ppcrypto.OpenKeyRotationEnvelope(xPriv, env); oerr == nil {
					decryptedSecret = sec
					break
				}
			}
		}
	}
	if len(decryptedSecret) != ppcrypto.GroupSecretSize {
		return nil
	}

	if err := gm.repo.RotateGroupKey(ctx, rot.GroupId, rot.NewKeyEpoch, decryptedSecret, rot.RevokedUserId); err != nil {
		return fmt.Errorf("apply inbound key rotation %s: persist: %w", rot.GroupId, err)
	}
	updated, err := gm.repo.GetGroup(ctx, rot.GroupId)
	if err != nil {
		return fmt.Errorf("apply inbound key rotation %s: reload: %w", rot.GroupId, err)
	}
	if err := gm.ensureGroupTopic(updated); err != nil {
		return fmt.Errorf("apply inbound key rotation %s: rejoin topic: %w", rot.GroupId, err)
	}
	gm.logger.Info("applied inbound group key rotation", "group_id", rot.GroupId, "new_epoch", rot.NewKeyEpoch)
	return nil
}

// IsPeerRevoked reports whether the device corresponding to libp2p peerIDStr is recorded in revoked_devices.
func (gm *GroupManager) IsPeerRevoked(ctx context.Context, peerIDStr string) bool {
	pid, err := peer.Decode(peerIDStr)
	if err != nil {
		return false
	}
	pub, err := pid.ExtractPublicKey()
	if err != nil || pub.Type() != libp2pcrypto.Ed25519 {
		return false
	}
	rawPub, err := pub.Raw()
	if err != nil || len(rawPub) != ed25519.PublicKeySize {
		return false
	}
	if devID, derr := ppcrypto.DeriveNodeID(ed25519.PublicKey(rawPub)); derr == nil {
		if rev, rerr := gm.repo.IsDeviceRevoked(ctx, devID); rerr == nil && rev {
			return true
		}
	}
	if rev, rerr := gm.repo.IsDevicePubKeyRevoked(ctx, rawPub); rerr == nil && rev {
		return true
	}
	return false
}

func peerIDToDeviceID(pid peer.ID) (string, bool) {
	pub, err := pid.ExtractPublicKey()
	if err != nil || pub.Type() != libp2pcrypto.Ed25519 {
		return "", false
	}
	rawPub, err := pub.Raw()
	if err != nil || len(rawPub) != ed25519.PublicKeySize {
		return "", false
	}
	devID, err := ppcrypto.DeriveNodeID(ed25519.PublicKey(rawPub))
	if err != nil {
		return "", false
	}
	return devID, true
}

func (gm *GroupManager) disconnectRevokedNodePub(nodePub []byte) {
	if len(nodePub) != ed25519.PublicKeySize {
		return
	}
	pub, err := libp2pcrypto.UnmarshalEd25519PublicKey(nodePub)
	if err != nil {
		return
	}
	pid, err := peer.IDFromPublicKey(pub)
	if err != nil || pid == gm.host.PeerID() {
		return
	}
	_ = gm.host.Raw().Network().ClosePeer(pid)
	gm.mu.Lock()
	delete(gm.peerUsers, pid)
	for _, peers := range gm.syncedGroupPeers {
		delete(peers, pid)
	}
	pidStr := pid.String()
	for _, byPeer := range gm.pexObserved {
		delete(byPeer, pidStr)
	}
	gm.mu.Unlock()
}

// RefreshLocalIdentity updates GroupManager's in-memory local peer mapping, SQLite peer row,
// and Tier 0 Self-Group after a live pairing adoption or identity recovery.
func (gm *GroupManager) RefreshLocalIdentity(ctx context.Context) error {
	nowUnix := gm.clock().UTC().Unix()
	gm.mu.Lock()
	gm.peerUsers[gm.host.PeerID()] = AuthenticatedPeer{
		PeerID:     gm.host.PeerID(),
		UserID:     gm.identity.UserID(),
		UserPubKey: gm.identity.UserPublicKey(),
		DeviceName: gm.identity.DeviceCertificate().GetDeviceName(),
	}
	gm.mu.Unlock()

	if err := gm.repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID:      gm.identity.UserID(),
		UserPubKey:  gm.identity.UserPublicKey(),
		DisplayName: gm.identity.DeviceCertificate().GetDeviceName(),
		FirstSeenAt: nowUnix,
		LastSeenAt:  nowUnix,
	}); err != nil {
		return fmt.Errorf("refresh local identity: upsert peer: %w", err)
	}
	if _, err := gm.EnsureSelfGroup(ctx); err != nil {
		return fmt.Errorf("refresh local identity: ensure self group: %w", err)
	}
	return nil
}

// JoinSelfGroupWithSecret refreshes local identity state, joins the paired Tier 0 Self-Group,
// and dials hostAddrs best-effort so Tier 0 Merkle-DAG sync begins immediately.
func (gm *GroupManager) JoinSelfGroupWithSecret(ctx context.Context, selfGroupID string, selfGroupSecret []byte, hostAddrs []string) error {
	if err := gm.RefreshLocalIdentity(ctx); err != nil {
		return err
	}
	for _, addrStr := range hostAddrs {
		trimmed := strings.TrimSpace(addrStr)
		if trimmed == "" {
			continue
		}
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		pid, cerr := gm.host.ConnectMultiaddr(dialCtx, trimmed)
		cancel()
		if cerr == nil && pid != "" && pid != gm.host.PeerID() && selfGroupID != "" {
			gm.triggerAsyncSync(selfGroupID, pid)
			break
		}
	}
	_ = selfGroupSecret
	return nil
}

// SubscribeAllEvents returns a channel delivering newly persisted GroupEvents across all joined
// groups (when groupIDs is empty) or strictly those listed in groupIDs, closing cleanly on ctx cancel.
func (gm *GroupManager) SubscribeAllEvents(ctx context.Context, groupIDs []string) (<-chan *pbv1.GroupEvent, error) {
	filter := make(map[string]struct{}, len(groupIDs))
	for _, gid := range groupIDs {
		trimmed := strings.TrimSpace(gid)
		if trimmed != "" {
			if _, err := gm.repo.GetGroup(ctx, trimmed); err != nil {
				return nil, fmt.Errorf("subscribe all events %s: %w", trimmed, err)
			}
			filter[trimmed] = struct{}{}
		}
	}

	ch := make(chan *pbv1.GroupEvent, 128)
	key := "*"
	if len(filter) == 1 {
		for gid := range filter {
			key = gid
		}
	}

	if key == "*" && len(filter) == 0 {
		gm.mu.Lock()
		gm.subscribers["*"] = append(gm.subscribers["*"], ch)
		gm.mu.Unlock()
		go gm.cleanupSubscriber(ctx, "*", ch)
		return ch, nil
	}
	if key != "*" {
		gm.mu.Lock()
		gm.subscribers[key] = append(gm.subscribers[key], ch)
		gm.mu.Unlock()
		go gm.cleanupSubscriber(ctx, key, ch)
		return ch, nil
	}

	// Multiple specific groupIDs: tap wildcard subscriber and forward matching groupIDs.
	rawCh := make(chan *pbv1.GroupEvent, 128)
	gm.mu.Lock()
	gm.subscribers["*"] = append(gm.subscribers["*"], rawCh)
	gm.mu.Unlock()
	go gm.cleanupSubscriber(ctx, "*", rawCh)

	go func() {
		defer close(ch)
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-rawCh:
				if !ok {
					return
				}
				if _, match := filter[ev.GroupId]; !match {
					continue
				}
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return ch, nil
}

func (gm *GroupManager) cleanupSubscriber(ctx context.Context, key string, ch chan *pbv1.GroupEvent) {
	select {
	case <-ctx.Done():
	case <-gm.ctx.Done():
	}
	gm.mu.Lock()
	defer gm.mu.Unlock()
	subs := gm.subscribers[key]
	for i, c := range subs {
		if c == ch {
			gm.subscribers[key] = append(subs[:i], subs[i+1:]...)
			close(ch)
			break
		}
	}
}

// ListGroups returns summaries for all joined groups.
func (gm *GroupManager) ListGroups(ctx context.Context) ([]*pbv1.GroupSummary, error) {
	groups, err := gm.repo.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*pbv1.GroupSummary, 0, len(groups))
	for _, g := range groups {
		sum, err := gm.groupSummaryFromRecord(ctx, &g)
		if err != nil {
			return nil, err
		}
		out = append(out, sum)
	}
	return out, nil
}

// ListEvents returns stored Merkle-DAG events for groupID.
func (gm *GroupManager) ListEvents(ctx context.Context, groupID string, headsOnly bool, limit int) ([]storage.GroupEventRecord, error) {
	if _, err := gm.repo.GetGroup(ctx, groupID); err != nil {
		return nil, fmt.Errorf("list events %s: %w", groupID, err)
	}
	return gm.repo.ListGroupEvents(ctx, groupID, headsOnly, limit)
}

func (gm *GroupManager) groupSummary(ctx context.Context, groupID string) (*pbv1.GroupSummary, error) {
	g, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return gm.groupSummaryFromRecord(ctx, g)
}

func (gm *GroupManager) groupSummaryFromRecord(ctx context.Context, g *storage.GroupRecord) (*pbv1.GroupSummary, error) {
	memberCount, err := gm.repo.CountGroupMembers(ctx, g.GroupID)
	if err != nil {
		return nil, err
	}
	eventCount, err := gm.repo.CountGroupEvents(ctx, g.GroupID)
	if err != nil {
		return nil, err
	}
	activePeers, _ := gm.ActiveGroupPeers(ctx, g.GroupID)
	activeContract, _ := gm.repo.GetActiveGroupContract(ctx, g.GroupID)
	allowBridge := false
	defaultVis, _ := contract.DefaultSwarmVisibilityForTier(g.Tier)
	if activeContract != nil {
		allowBridge = activeContract.AllowPublicSwarmBridge
		if activeContract.DefaultSwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
			defaultVis = activeContract.DefaultSwarmVisibility
		}
	}
	return &pbv1.GroupSummary{
		GroupId:                g.GroupID,
		Name:                   g.Name,
		Tier:                   g.Tier,
		KeyEpoch:               g.KeyEpoch,
		LocalPoolCapBytes:      g.LocalPoolCapBytes,
		MemberCount:            uint32(memberCount),
		EventCount:             uint32(eventCount),
		ActivePeerCount:        uint32(len(activePeers)),
		CreatedAt:              g.CreatedAt,
		AllowPublicSwarmBridge: allowBridge,
		DefaultSwarmVisibility: defaultVis,
	}, nil
}

// GroupTopicName computes the canonical GossipSub topic /peerpolis/group/<hex(RendezvousKey)>.
func GroupTopicName(groupSecret []byte, groupID string, dayBucket int64) (topicName string, rendezvousHex string) {
	rKey := ppcrypto.DeriveRendezvousKey(groupSecret, groupID, dayBucket)
	rendezvousHex = hex.EncodeToString(rKey)
	return "/peerpolis/group/" + rendezvousHex, rendezvousHex
}

// CheckTopicRotation checks whether the UTC day bucket has advanced and rotates GossipSub
// topics to the new rotating RendezvousKey when needed.
func (gm *GroupManager) CheckTopicRotation(ctx context.Context) error {
	groups, err := gm.repo.ListGroups(ctx)
	if err != nil {
		return err
	}
	for i := range groups {
		g := groups[i]
		if err := gm.ensureGroupTopic(&g); err != nil {
			return fmt.Errorf("rotate topic for group %s: %w", g.GroupID, err)
		}
	}
	return nil
}

func (gm *GroupManager) ensureGroupTopic(g *storage.GroupRecord) error {
	// GROUP_TIER_PUBLIC has group_secret = NULL and uses Ultrapeer Search (/peerpolis/search/1.0.0)
	// rather than replicating a global encrypted GossipSub log.
	if g.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return nil
	}
	if len(g.GroupSecret) != ppcrypto.GroupSecretSize {
		return fmt.Errorf("group %s: invalid group secret length %d", g.GroupID, len(g.GroupSecret))
	}
	dayBucket := ppcrypto.UTCDayBucket(gm.clock())
	topicName, rendezvousHex := GroupTopicName(g.GroupSecret, g.GroupID, dayBucket)

	gm.mu.Lock()
	if gm.closed {
		gm.mu.Unlock()
		return errors.New("group manager closed")
	}
	existing := gm.runtimes[g.GroupID]
	if existing != nil && existing.topicName == topicName {
		gm.mu.Unlock()
		return nil
	}
	gm.mu.Unlock()

	topic, err := gm.host.PubSub().Join(topicName)
	if err != nil {
		return fmt.Errorf("join gossipsub topic %s: %w", topicName, err)
	}
	sub, err := topic.Subscribe()
	if err != nil {
		_ = topic.Close()
		return fmt.Errorf("subscribe gossipsub topic %s: %w", topicName, err)
	}

	rtCtx, rtCancel := context.WithCancel(gm.ctx)
	rt := &groupRuntime{
		groupID:       g.GroupID,
		dayBucket:     dayBucket,
		rendezvousHex: rendezvousHex,
		topicName:     topicName,
		topic:         topic,
		sub:           sub,
		cancel:        rtCancel,
	}

	gm.mu.Lock()
	if gm.closed {
		gm.mu.Unlock()
		rtCancel()
		sub.Cancel()
		_ = topic.Close()
		return errors.New("group manager closed")
	}
	old := gm.runtimes[g.GroupID]
	gm.runtimes[g.GroupID] = rt
	gm.mu.Unlock()

	if old != nil {
		old.cancel()
		old.sub.Cancel()
		_ = old.topic.Close()
	}

	gm.wg.Add(1)
	go gm.consumeTopic(rtCtx, rt)
	return nil
}

func (gm *GroupManager) consumeTopic(ctx context.Context, rt *groupRuntime) {
	defer gm.wg.Done()
	for {
		msg, err := rt.sub.Next(ctx)
		if err != nil {
			return
		}
		originPeer := msg.GetFrom()
		if originPeer == "" {
			originPeer = msg.ReceivedFrom
		}
		if msg.ReceivedFrom == gm.host.PeerID() || originPeer == gm.host.PeerID() {
			continue
		}
		var env pbv1.EncryptedGroupEnvelope
		if err := proto.Unmarshal(msg.Data, &env); err != nil {
			gm.logger.Debug("gossipsub: ignoring non-envelope payload", "group_id", rt.groupID, "peer_id", originPeer.String())
			continue
		}
		if _, err := gm.IngestEnvelope(ctx, rt.groupID, &env, originPeer); err != nil {
			gm.logger.Warn("gossipsub: rejected invalid envelope", "group_id", rt.groupID, "peer_id", originPeer.String(), "err", err)
		}
	}
}

func (gm *GroupManager) onPeerConnected(remotePeer peer.ID) {
	if remotePeer == "" || remotePeer == gm.host.PeerID() {
		return
	}
	gm.mu.RLock()
	if gm.closed {
		gm.mu.RUnlock()
		return
	}
	groupIDs := make([]string, 0, len(gm.runtimes))
	for gid := range gm.runtimes {
		groupIDs = append(groupIDs, gid)
	}
	gm.mu.RUnlock()

	for _, gid := range groupIDs {
		gm.triggerAsyncSync(gid, remotePeer)
	}
}

func (gm *GroupManager) triggerAsyncSync(groupID string, remotePeer peer.ID) {
	gm.mu.RLock()
	closed := gm.closed
	gm.mu.RUnlock()
	if closed {
		return
	}
	gm.wg.Add(1)
	go func() {
		defer gm.wg.Done()
		if err := gm.SyncGroupWithPeer(gm.ctx, groupID, remotePeer); err != nil {
			// Peers may not belong to all of our groups; log at debug level.
			gm.logger.Debug("background group sync did not complete", "group_id", groupID, "peer_id", remotePeer.String(), "err", err)
		}
	}()
}

func (gm *GroupManager) advertiseAndDiscoverAll(ctx context.Context) {
	gm.mu.RLock()
	rts := make([]*groupRuntime, 0, len(gm.runtimes))
	for _, rt := range gm.runtimes {
		rts = append(rts, rt)
	}
	gm.mu.RUnlock()

	for _, rt := range rts {
		if ctx.Err() != nil {
			return
		}
		advCtx, advCancel := context.WithTimeout(ctx, 10*time.Second)
		if err := gm.host.AdvertiseRendezvous(advCtx, rt.rendezvousHex); err != nil {
			gm.logger.Debug("dht rendezvous advertise skipped/failed", "group_id", rt.groupID, "err", err)
		}
		peers, err := gm.host.FindRendezvousPeers(advCtx, rt.rendezvousHex)
		advCancel()
		if err != nil {
			continue
		}
		for _, pi := range peers {
			dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
			if err := gm.host.Raw().Connect(dialCtx, pi); err == nil {
				gm.host.recordPeerSource(pi.ID, "dht")
				gm.triggerAsyncSync(rt.groupID, pi.ID)
			}
			dialCancel()
		}
	}
}

// Close stops all topic listeners, unregisters the sync stream handler, and waits for goroutines.
func (gm *GroupManager) Close() error {
	gm.mu.Lock()
	if gm.closed {
		gm.mu.Unlock()
		return nil
	}
	gm.closed = true
	runtimes := gm.runtimes
	gm.runtimes = make(map[string]*groupRuntime)
	gm.mu.Unlock()

	gm.host.Raw().RemoveStreamHandler(SyncProtocolID)
	gm.cancel()

	var errs []error
	for _, rt := range runtimes {
		rt.cancel()
		rt.sub.Cancel()
		if err := rt.topic.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	gm.wg.Wait()
	return errors.Join(errs...)
}
