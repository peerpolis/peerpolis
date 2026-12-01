package session

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// SessionTopicPrefix is the canonical GossipSub topic prefix for ephemeral group Listening Parties.
	SessionTopicPrefix = "/peerpolis/session/"

	// DefaultHeartbeatInterval is the cadence for ephemeral participant heartbeats.
	DefaultHeartbeatInterval = 5 * time.Second
	// DefaultParticipantTTL is the inactivity window after which a silent peer/host is evicted.
	DefaultParticipantTTL = 15 * time.Second
	// maxSessionClockSkew rejects frames with timestamps wildly outside local wall clock.
	maxSessionClockSkew = 5 * time.Minute
)

// GroupDirectory provides read-only access to group secrets, active membership, and Milestone 7
// revoked-device tombstones without creating circular imports with internal/control.
type GroupDirectory interface {
	GetGroup(ctx context.Context, groupID string) (*storage.GroupRecord, error)
	IsGroupMember(ctx context.Context, groupID, userID string) (bool, error)
	IsDeviceRevoked(ctx context.Context, deviceID string, nodePubKey, devicePubKey []byte) (bool, error)
}

// ManagerConfig configures the ephemeral group Listening Party Manager.
type ManagerConfig struct {
	HeartbeatInterval time.Duration
	ParticipantTTL    time.Duration
	Clock             func() time.Time
	Logger            *slog.Logger
}

type sessionSubscriber struct {
	groupID string // empty = all groups
	ch      chan *pbv1.WatchGroupSessionEvent
}

type roomRuntime struct {
	mu          sync.Mutex
	groupID     string
	topicName   string
	topic       *pubsub.Topic
	sub         *pubsub.Subscription
	room        *RoomState
	displayName string
	cancel      context.CancelFunc
}

// Manager coordinates ephemeral Listening Parties across joined groups over dedicated
// GossipSub topics (/peerpolis/session/<group_id>) with zero SQLite persistence.
type Manager struct {
	ps       *pubsub.PubSub
	peerID   peer.ID
	identity *ppcrypto.Identity
	dir      GroupDirectory
	clock    func() time.Time
	logger   *slog.Logger

	heartbeatInterval time.Duration
	participantTTL    time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.RWMutex
	rooms       map[string]*roomRuntime
	subscribers map[uint64]*sessionSubscriber
	nextSubID   uint64
	closed      bool
}

// SessionTopicName returns the canonical GossipSub topic /peerpolis/session/<group_id>.
func SessionTopicName(groupID string) string {
	return SessionTopicPrefix + groupID
}

// NewManager constructs an ephemeral group session Manager backed by libp2p GossipSub.
func NewManager(
	ps *pubsub.PubSub,
	localPeerID peer.ID,
	id *ppcrypto.Identity,
	dir GroupDirectory,
	cfg ManagerConfig,
) (*Manager, error) {
	if id == nil || dir == nil {
		return nil, errors.New("new session manager: identity and group directory are required")
	}
	if localPeerID == "" {
		return nil, errors.New("new session manager: local peer_id is required")
	}

	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = DefaultHeartbeatInterval
	}
	ttl := cfg.ParticipantTTL
	if ttl <= 0 {
		ttl = DefaultParticipantTTL
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	mCtx, cancel := context.WithCancel(context.Background())
	return &Manager{
		ps:                ps,
		peerID:            localPeerID,
		identity:          id,
		dir:               dir,
		clock:             clock,
		logger:            logger,
		heartbeatInterval: hb,
		participantTTL:    ttl,
		ctx:               mCtx,
		cancel:            cancel,
		rooms:             make(map[string]*roomRuntime),
		subscribers:       make(map[uint64]*sessionSubscriber),
	}, nil
}

// Run executes the background heartbeat and participant-TTL eviction loop until ctx is canceled.
func (m *Manager) Run(ctx context.Context) error {
	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return m.Close()
		case <-m.ctx.Done():
			return nil
		case <-ticker.C:
			m.tickAllRooms(ctx)
		}
	}
}

// Close cleanly broadcasts LEAVE for all joined rooms, cancels subscriptions, and closes watchers.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	rooms := make([]*roomRuntime, 0, len(m.rooms))
	for _, rt := range m.rooms {
		rooms = append(rooms, rt)
	}
	m.rooms = make(map[string]*roomRuntime)
	subs := m.subscribers
	m.subscribers = make(map[uint64]*sessionSubscriber)
	m.mu.Unlock()

	leaveCtx, leaveCancel := context.WithTimeout(context.Background(), 2*time.Second)
	for _, rt := range rooms {
		m.broadcastLeaveBestEffort(leaveCtx, rt)
		rt.cancel()
		if rt.sub != nil {
			rt.sub.Cancel()
		}
		if rt.topic != nil {
			_ = rt.topic.Close()
		}
	}
	leaveCancel()

	m.cancel()
	m.wg.Wait()

	for _, s := range subs {
		close(s.ch)
	}
	return nil
}

// JoinGroupSession joins (or returns the active state of) the ephemeral Listening Party for groupID.
func (m *Manager) JoinGroupSession(ctx context.Context, groupID string, displayName string) (*pbv1.SessionState, error) {
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return nil, errors.New("join group session: group_id is required")
	}

	group, err := m.dir.GetGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("join group session %s: %w", groupID, err)
	}
	if err := m.verifyLocalMembership(ctx, group); err != nil {
		return nil, fmt.Errorf("join group session %s: %w", groupID, err)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("join group session: session manager closed")
	}
	if existing, ok := m.rooms[groupID]; ok {
		m.mu.Unlock()
		existing.mu.Lock()
		snap := existing.room.Snapshot()
		existing.mu.Unlock()
		return snap, nil
	}
	m.mu.Unlock()

	name := strings.TrimSpace(displayName)
	if name == "" {
		name = m.identity.DeviceCertificate().GetDeviceName()
	}
	nowMS := m.nowMS()
	localPart := m.localParticipant(name, nowMS)
	room := NewRoomState(groupID, localPart, nowMS)

	topicName := SessionTopicName(groupID)
	var (
		topic *pubsub.Topic
		sub   *pubsub.Subscription
	)
	if m.ps != nil {
		topic, err = m.ps.Join(topicName)
		if err != nil {
			return nil, fmt.Errorf("join group session %s: join topic %s: %w", groupID, topicName, err)
		}
		sub, err = topic.Subscribe()
		if err != nil {
			_ = topic.Close()
			return nil, fmt.Errorf("join group session %s: subscribe topic %s: %w", groupID, topicName, err)
		}
	}

	rtCtx, rtCancel := context.WithCancel(m.ctx)
	rt := &roomRuntime{
		groupID:     groupID,
		topicName:   topicName,
		topic:       topic,
		sub:         sub,
		room:        room,
		displayName: name,
		cancel:      rtCancel,
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		rtCancel()
		if sub != nil {
			sub.Cancel()
		}
		if topic != nil {
			_ = topic.Close()
		}
		return nil, errors.New("join group session: session manager closed")
	}
	if existing, ok := m.rooms[groupID]; ok {
		m.mu.Unlock()
		rtCancel()
		if sub != nil {
			sub.Cancel()
		}
		if topic != nil {
			_ = topic.Close()
		}
		existing.mu.Lock()
		snap := existing.room.Snapshot()
		existing.mu.Unlock()
		return snap, nil
	}
	m.rooms[groupID] = rt
	m.mu.Unlock()

	if sub != nil {
		m.wg.Add(1)
		go m.consumeRoom(rtCtx, rt)
	}

	rt.mu.Lock()
	snap := rt.room.Snapshot()
	rt.mu.Unlock()

	// Announce presence immediately so peers with active state respond with STATE_SYNC.
	if err := m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
		GroupId:      groupID,
		SessionId:    snap.SessionId,
		Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT,
		SenderPeerId: m.peerID.String(),
		SentAtMs:     nowMS,
		Participant:  localPart,
		State: &pbv1.SessionState{
			SessionId:  snap.SessionId,
			GroupId:    groupID,
			Version:    snap.Version,
			HostPeerId: snap.HostPeerId,
		},
	}); err != nil {
		m.logger.Debug("session initial heartbeat publish failed", "group_id", groupID, "err", err)
	}

	m.emit(&pbv1.WatchGroupSessionEvent{
		Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_PARTICIPANT_JOINED,
		GroupId:     groupID,
		TimestampMs: nowMS,
		State:       snap,
		ActorPeerId: m.peerID.String(),
		ActorUserId: m.identity.UserID(),
	})

	return snap, nil
}

// LeaveGroupSession broadcasts a signed LEAVE frame (triggering immediate host handoff on
// remaining peers if we were host) and tears down the local ephemeral room subscription.
func (m *Manager) LeaveGroupSession(ctx context.Context, groupID string) (bool, error) {
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return false, errors.New("leave group session: group_id is required")
	}

	m.mu.Lock()
	rt, ok := m.rooms[groupID]
	if ok {
		delete(m.rooms, groupID)
	}
	m.mu.Unlock()

	if !ok {
		return false, nil
	}

	nowMS := m.nowMS()
	m.broadcastLeaveBestEffort(ctx, rt)

	rt.cancel()
	if rt.sub != nil {
		rt.sub.Cancel()
	}
	if rt.topic != nil {
		_ = rt.topic.Close()
	}

	rt.mu.Lock()
	snap := rt.room.Snapshot()
	rt.mu.Unlock()

	m.emit(&pbv1.WatchGroupSessionEvent{
		Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_SESSION_ENDED,
		GroupId:     groupID,
		TimestampMs: nowMS,
		State:       snap,
		ActorPeerId: m.peerID.String(),
		ActorUserId: m.identity.UserID(),
	})
	return true, nil
}

// SendSessionCommand validates and applies cmd locally, broadcasts a signed/encrypted
// SessionEnvelope to /peerpolis/session/<group_id>, and returns the updated SessionState.
func (m *Manager) SendSessionCommand(ctx context.Context, groupID string, cmd *pbv1.SessionCommand) (*pbv1.SessionState, error) {
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return nil, errors.New("send session command: group_id is required")
	}
	if cmd == nil {
		return nil, fmt.Errorf("%w: nil command", ErrInvalidCommand)
	}

	m.mu.RLock()
	rt, ok := m.rooms[groupID]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSessionNotJoined, groupID)
	}

	cmdCopy := proto.Clone(cmd).(*pbv1.SessionCommand)
	nowMS := m.nowMS()
	if cmdCopy.IssuedAtMs <= 0 {
		cmdCopy.IssuedAtMs = nowMS
	}

	rt.mu.Lock()
	rt.room.TouchLocal(nowMS)
	mutated, hostChanged, err := rt.room.ApplyCommand(m.peerID.String(), m.identity.UserID(), cmdCopy, nowMS)
	if err != nil {
		rt.mu.Unlock()
		return nil, err
	}
	snap := rt.room.Snapshot()
	localPart := m.localParticipant(rt.displayName, nowMS)
	rt.mu.Unlock()

	env := &pbv1.SessionEnvelope{
		GroupId:      groupID,
		SessionId:    snap.SessionId,
		Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_COMMAND,
		SenderPeerId: m.peerID.String(),
		SentAtMs:     nowMS,
		Command:      cmdCopy,
		Participant:  localPart,
	}
	if mutated {
		env.State = snap
	}
	if err := m.publishFrame(ctx, rt, env); err != nil {
		m.logger.Warn("session command publish failed", "group_id", groupID, "cmd", cmdCopy.Type.String(), "err", err)
	}

	switch {
	case cmdCopy.Type == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION:
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_REACTION,
			GroupId:     groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     cmdCopy,
			ActorPeerId: m.peerID.String(),
			ActorUserId: m.identity.UserID(),
		})
	case hostChanged:
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_HOST_CHANGED,
			GroupId:     groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     cmdCopy,
			ActorPeerId: m.peerID.String(),
			ActorUserId: m.identity.UserID(),
		})
	case mutated:
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_STATE_UPDATED,
			GroupId:     groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     cmdCopy,
			ActorPeerId: m.peerID.String(),
			ActorUserId: m.identity.UserID(),
		})
	}

	return snap, nil
}

// GetGroupSession returns the current SessionState for groupID, or (nil, false) if not active.
func (m *Manager) GetGroupSession(groupID string) (*pbv1.SessionState, bool) {
	m.mu.RLock()
	rt, ok := m.rooms[strings.TrimSpace(groupID)]
	m.mu.RUnlock()
	if !ok {
		return nil, false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.room.Snapshot(), true
}

// ListActiveSessions returns snapshots of all currently joined ephemeral group sessions
// ordered deterministically by group_id.
func (m *Manager) ListActiveSessions() []*pbv1.SessionState {
	m.mu.RLock()
	rooms := make([]*roomRuntime, 0, len(m.rooms))
	for _, rt := range m.rooms {
		rooms = append(rooms, rt)
	}
	m.mu.RUnlock()

	sort.Slice(rooms, func(i, j int) bool { return rooms[i].groupID < rooms[j].groupID })
	out := make([]*pbv1.SessionState, 0, len(rooms))
	for _, rt := range rooms {
		rt.mu.Lock()
		out = append(out, rt.room.Snapshot())
		rt.mu.Unlock()
	}
	return out
}

// Watch subscribes to live WatchGroupSessionEvents for groupID (or all active groups when empty).
// The returned channel closes automatically when ctx is canceled or Manager closes.
func (m *Manager) Watch(ctx context.Context, groupID string) <-chan *pbv1.WatchGroupSessionEvent {
	ch := make(chan *pbv1.WatchGroupSessionEvent, 64)
	trimmed := strings.TrimSpace(groupID)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		close(ch)
		return ch
	}
	id := m.nextSubID
	m.nextSubID++
	m.subscribers[id] = &sessionSubscriber{
		groupID: trimmed,
		ch:      ch,
	}
	m.mu.Unlock()

	go func() {
		select {
		case <-ctx.Done():
		case <-m.ctx.Done():
		}
		m.mu.Lock()
		sub, ok := m.subscribers[id]
		if ok {
			delete(m.subscribers, id)
		}
		m.mu.Unlock()
		if ok {
			close(sub.ch)
		}
	}()

	return ch
}

// EncodeWireFrame signs env with the local device key and AEAD-encrypts it with the group's
// active GroupSecret (for non-public groups), returning bytes ready for GossipSub publication.
func (m *Manager) EncodeWireFrame(ctx context.Context, env *pbv1.SessionEnvelope) ([]byte, error) {
	if env == nil || env.GroupId == "" {
		return nil, errors.New("encode session wire frame: group_id is required")
	}
	group, err := m.dir.GetGroup(ctx, env.GroupId)
	if err != nil {
		return nil, fmt.Errorf("encode session wire frame %s: %w", env.GroupId, err)
	}

	cloned := proto.Clone(env).(*pbv1.SessionEnvelope)
	cloned.KeyEpoch = group.KeyEpoch
	if cloned.SenderPeerId == "" {
		cloned.SenderPeerId = m.peerID.String()
	}
	if cloned.SentAtMs <= 0 {
		cloned.SentAtMs = m.nowMS()
	}
	if err := m.identity.SignSessionEnvelope(cloned); err != nil {
		return nil, fmt.Errorf("encode session wire frame %s: %w", env.GroupId, err)
	}

	plain, err := ppcrypto.MarshalDeterministic(cloned)
	if err != nil {
		return nil, fmt.Errorf("encode session wire frame %s: marshal: %w", env.GroupId, err)
	}

	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return plain, nil
	}
	enc, err := ppcrypto.SealSessionEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, plain)
	if err != nil {
		return nil, fmt.Errorf("encode session wire frame %s: %w", env.GroupId, err)
	}
	return ppcrypto.MarshalDeterministic(enc)
}

// DecodeAndVerifyWireFrame decrypts (for non-public groups), verifies the Ed25519 signature,
// DeviceCertificate, PeerID binding, group membership, and Milestone 7 device revocation tombstones.
func (m *Manager) DecodeAndVerifyWireFrame(
	ctx context.Context,
	expectedGroupID string,
	raw []byte,
	fromPeer peer.ID,
) (*pbv1.SessionEnvelope, error) {
	if expectedGroupID == "" || len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty group_id or payload", ErrUnauthorizedPeer)
	}
	group, err := m.dir.GetGroup(ctx, expectedGroupID)
	if err != nil {
		return nil, fmt.Errorf("%w: load group %s: %v", ErrUnauthorizedPeer, expectedGroupID, err)
	}

	var plain []byte
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		plain = raw
	} else {
		var enc pbv1.EncryptedGroupEnvelope
		if err := proto.Unmarshal(raw, &enc); err != nil {
			return nil, fmt.Errorf("%w: unmarshal encrypted envelope: %v", ErrUnauthorizedPeer, err)
		}
		if enc.GroupId != expectedGroupID {
			return nil, fmt.Errorf("%w: envelope group_id %q != %q", ErrUnauthorizedPeer, enc.GroupId, expectedGroupID)
		}
		if enc.KeyEpoch != group.KeyEpoch {
			return nil, fmt.Errorf("%w: key_epoch mismatch (got %d, want %d)", ErrUnauthorizedPeer, enc.KeyEpoch, group.KeyEpoch)
		}
		plain, err = ppcrypto.OpenSessionEnvelope(&enc, group.GroupSecret)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnauthorizedPeer, err)
		}
	}

	var se pbv1.SessionEnvelope
	if err := proto.Unmarshal(plain, &se); err != nil {
		return nil, fmt.Errorf("%w: unmarshal session envelope: %v", ErrUnauthorizedPeer, err)
	}
	if se.GroupId != expectedGroupID {
		return nil, fmt.Errorf("%w: session group_id %q != %q", ErrUnauthorizedPeer, se.GroupId, expectedGroupID)
	}
	if group.Tier != pbv1.GroupTier_GROUP_TIER_PUBLIC && se.KeyEpoch != group.KeyEpoch {
		return nil, fmt.Errorf("%w: inner key_epoch %d != %d", ErrUnauthorizedPeer, se.KeyEpoch, group.KeyEpoch)
	}

	now := m.clock()
	if err := ppcrypto.VerifySessionEnvelope(&se, now); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnauthorizedPeer, err)
	}

	// Verify sender_peer_id cryptographically matches DeviceCertificate.NodePubKey and libp2p sender.
	certPeerID, err := peerIDFromEd25519Pub(se.SenderDeviceCert.NodePubKey)
	if err != nil {
		return nil, fmt.Errorf("%w: derive peer_id from cert: %v", ErrUnauthorizedPeer, err)
	}
	if se.SenderPeerId != certPeerID.String() {
		return nil, fmt.Errorf("%w: sender_peer_id %q does not match cert peer_id %q", ErrUnauthorizedPeer, se.SenderPeerId, certPeerID.String())
	}
	if fromPeer != "" && fromPeer != certPeerID {
		return nil, fmt.Errorf("%w: libp2p origin %q does not match sender_peer_id %q", ErrUnauthorizedPeer, fromPeer.String(), se.SenderPeerId)
	}

	// Reject stale or wildly future-dated frames.
	if se.SentAtMs > 0 {
		diff := now.UTC().UnixMilli() - se.SentAtMs
		if diff < 0 {
			diff = -diff
		}
		if time.Duration(diff)*time.Millisecond > maxSessionClockSkew {
			return nil, fmt.Errorf("%w: excessive clock skew (%dms)", ErrUnauthorizedPeer, diff)
		}
	}

	// Enforce Milestone 7 revoked-device tombstones.
	revoked, err := m.dir.IsDeviceRevoked(
		ctx,
		se.SenderDeviceId,
		se.SenderDeviceCert.NodePubKey,
		ppcrypto.EffectiveDevicePubKey(se.SenderDeviceCert),
	)
	if err != nil {
		return nil, fmt.Errorf("check device revocation: %w", err)
	}
	if revoked {
		return nil, fmt.Errorf("%w: %w", ErrUnauthorizedPeer, identity.ErrDeviceRevoked)
	}

	// Enforce active group membership for non-public groups.
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if se.SenderUserId != m.identity.UserID() {
			return nil, fmt.Errorf("%w: tier 0 sender %s != local user", ErrUnauthorizedPeer, se.SenderUserId)
		}
	} else if group.Tier != pbv1.GroupTier_GROUP_TIER_PUBLIC {
		isMember, merr := m.dir.IsGroupMember(ctx, group.GroupID, se.SenderUserId)
		if merr != nil {
			return nil, fmt.Errorf("check group membership: %w", merr)
		}
		if !isMember {
			return nil, fmt.Errorf("%w: user %s is not an active member of group %s", ErrUnauthorizedPeer, se.SenderUserId, group.GroupID)
		}
	}

	return &se, nil
}

// IngestWireFrame verifies an inbound raw frame and merges it into the joined room for expectedGroupID.
// Exported so unit tests can exercise the full security & state pipeline directly without libp2p.
func (m *Manager) IngestWireFrame(ctx context.Context, expectedGroupID string, raw []byte, fromPeer peer.ID) error {
	se, err := m.DecodeAndVerifyWireFrame(ctx, expectedGroupID, raw, fromPeer)
	if err != nil {
		return err
	}

	m.mu.RLock()
	rt, ok := m.rooms[expectedGroupID]
	m.mu.RUnlock()
	if !ok {
		return nil
	}
	return m.applyVerifiedEnvelope(ctx, rt, se)
}

func (m *Manager) applyVerifiedEnvelope(ctx context.Context, rt *roomRuntime, se *pbv1.SessionEnvelope) error {
	nowMS := m.nowMS()
	part := se.Participant
	if part == nil {
		part = &pbv1.SessionParticipant{
			UserId:      se.SenderUserId,
			PeerId:      se.SenderPeerId,
			DeviceId:    se.SenderDeviceId,
			DisplayName: se.SenderDeviceCert.GetDeviceName(),
			LastSeenMs:  se.SentAtMs,
		}
	} else {
		part = cloneParticipant(part)
		part.UserId = se.SenderUserId
		part.PeerId = se.SenderPeerId
		part.DeviceId = se.SenderDeviceId
		if part.LastSeenMs <= 0 {
			part.LastSeenMs = se.SentAtMs
		}
	}

	var (
		res           MergeResult
		snap          *pbv1.SessionState
		isReaction    bool
		sendSyncReply bool
		sendClaimSync bool
		sendPullBeat  bool
	)

	rt.mu.Lock()
	switch se.Kind {
	case pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT:
		var remoteVer uint64
		if se.State != nil {
			remoteVer = se.State.Version
		}
		res = rt.room.RecordHeartbeat(part, remoteVer)
		sendSyncReply = res.NeedsSyncReply
		if remoteVer > rt.room.Version() {
			sendPullBeat = true
		}

	case pbv1.SessionFrameKind_SESSION_FRAME_KIND_LEAVE:
		res = rt.room.HandleParticipantLeave(se.SenderPeerId, se.SentAtMs, nowMS)
		sendClaimSync = res.BecameHost

	case pbv1.SessionFrameKind_SESSION_FRAME_KIND_STATE_SYNC:
		if resPart := rt.room.RecordHeartbeat(part, se.GetState().GetVersion()); len(resPart.ParticipantsJoined) > 0 {
			res.ParticipantsJoined = append(res.ParticipantsJoined, resPart.ParticipantsJoined...)
		}
		if se.State != nil {
			mres := rt.room.MergeRemoteState(se.State, se.SenderPeerId, nowMS)
			res = mergeResults(res, mres)
			sendSyncReply = mres.NeedsSyncReply
		}

	case pbv1.SessionFrameKind_SESSION_FRAME_KIND_COMMAND:
		if resPart := rt.room.RecordHeartbeat(part, se.GetState().GetVersion()); len(resPart.ParticipantsJoined) > 0 {
			res.ParticipantsJoined = append(res.ParticipantsJoined, resPart.ParticipantsJoined...)
		}
		cmd := se.Command
		if cmd != nil && cmd.Type == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION {
			isReaction = true
		} else {
			// Enforce host authorization on host-only playback/transfer commands before accepting state.
			if cmd != nil && IsHostCommand(cmd.Type) {
				curHost := rt.room.HostPeerID()
				if curHost != "" && curHost != se.SenderPeerId {
					// Reject unauthorized host command unless sender is legitimately the host of a newer state
					// (e.g., after host handoff/transfer where our local view hasn't pruned the old host yet).
					remoteState := se.State
					if remoteState == nil || remoteState.Version <= rt.room.Version() {
						rt.mu.Unlock()
						return fmt.Errorf("%w: %s is not host (%s)", ErrNotHost, se.SenderPeerId, curHost)
					}
				}
			}
			if se.State != nil {
				mres := rt.room.MergeRemoteState(se.State, se.SenderPeerId, nowMS)
				res = mergeResults(res, mres)
				sendSyncReply = mres.NeedsSyncReply
			} else if cmd != nil {
				mutated, hostChanged, err := rt.room.ApplyCommand(se.SenderPeerId, se.SenderUserId, cmd, se.SentAtMs)
				if err != nil {
					rt.mu.Unlock()
					return err
				}
				res.StateChanged = res.StateChanged || mutated
				if hostChanged {
					res.HostChanged = true
					res.NewHostPeerID = rt.room.HostPeerID()
				}
			}
		}
	}
	snap = rt.room.Snapshot()
	localPart := m.localParticipant(rt.displayName, nowMS)
	rt.mu.Unlock()

	if sendClaimSync || sendSyncReply {
		if err := m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
			GroupId:      rt.groupID,
			SessionId:    snap.SessionId,
			Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_STATE_SYNC,
			SenderPeerId: m.peerID.String(),
			SentAtMs:     nowMS,
			State:        snap,
			Participant:  localPart,
		}); err != nil {
			m.logger.Debug("session state sync reply failed", "group_id", rt.groupID, "err", err)
		}
	} else if sendPullBeat {
		if err := m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
			GroupId:      rt.groupID,
			SessionId:    snap.SessionId,
			Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT,
			SenderPeerId: m.peerID.String(),
			SentAtMs:     nowMS,
			Participant:  localPart,
			State: &pbv1.SessionState{
				SessionId:  snap.SessionId,
				GroupId:    rt.groupID,
				Version:    snap.Version,
				HostPeerId: snap.HostPeerId,
			},
		}); err != nil {
			m.logger.Debug("session pull heartbeat failed", "group_id", rt.groupID, "err", err)
		}
	}

	if isReaction {
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_REACTION,
			GroupId:     rt.groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     se.Command,
			ActorPeerId: se.SenderPeerId,
			ActorUserId: se.SenderUserId,
		})
		return nil
	}

	for _, joinedPeer := range res.ParticipantsJoined {
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_PARTICIPANT_JOINED,
			GroupId:     rt.groupID,
			TimestampMs: nowMS,
			State:       snap,
			ActorPeerId: joinedPeer,
			ActorUserId: se.SenderUserId,
		})
	}
	for _, leftPeer := range res.ParticipantsLeft {
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_PARTICIPANT_LEFT,
			GroupId:     rt.groupID,
			TimestampMs: nowMS,
			State:       snap,
			ActorPeerId: leftPeer,
			ActorUserId: se.SenderUserId,
		})
	}
	if res.HostChanged {
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_HOST_CHANGED,
			GroupId:     rt.groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     se.Command,
			ActorPeerId: se.SenderPeerId,
			ActorUserId: se.SenderUserId,
		})
	} else if res.StateChanged && len(res.ParticipantsJoined) == 0 && len(res.ParticipantsLeft) == 0 {
		m.emit(&pbv1.WatchGroupSessionEvent{
			Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_STATE_UPDATED,
			GroupId:     rt.groupID,
			TimestampMs: nowMS,
			State:       snap,
			Command:     se.Command,
			ActorPeerId: se.SenderPeerId,
			ActorUserId: se.SenderUserId,
		})
	}
	return nil
}

func (m *Manager) consumeRoom(ctx context.Context, rt *roomRuntime) {
	defer m.wg.Done()
	for {
		msg, err := rt.sub.Next(ctx)
		if err != nil {
			return
		}
		originPeer := msg.GetFrom()
		if originPeer == "" {
			originPeer = msg.ReceivedFrom
		}
		if msg.ReceivedFrom == m.peerID || originPeer == m.peerID {
			continue
		}
		if err := m.IngestWireFrame(ctx, rt.groupID, msg.Data, originPeer); err != nil {
			m.logger.Warn("session: rejected inbound frame",
				"group_id", rt.groupID,
				"peer_id", originPeer.String(),
				"err", err,
			)
		}
	}
}

func (m *Manager) tickAllRooms(ctx context.Context) {
	m.mu.RLock()
	rooms := make([]*roomRuntime, 0, len(m.rooms))
	for _, rt := range m.rooms {
		rooms = append(rooms, rt)
	}
	m.mu.RUnlock()

	nowMS := m.nowMS()
	ttlMS := m.participantTTL.Milliseconds()

	for _, rt := range rooms {
		rt.mu.Lock()
		rt.room.TouchLocal(nowMS)
		res := rt.room.PruneExpired(nowMS, ttlMS)
		snap := rt.room.Snapshot()
		localPart := m.localParticipant(rt.displayName, nowMS)
		rt.mu.Unlock()

		if res.BecameHost {
			if err := m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
				GroupId:      rt.groupID,
				SessionId:    snap.SessionId,
				Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_STATE_SYNC,
				SenderPeerId: m.peerID.String(),
				SentAtMs:     nowMS,
				State:        snap,
				Participant:  localPart,
			}); err != nil {
				m.logger.Debug("session host-handoff sync failed", "group_id", rt.groupID, "err", err)
			}
		} else {
			if err := m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
				GroupId:      rt.groupID,
				SessionId:    snap.SessionId,
				Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_HEARTBEAT,
				SenderPeerId: m.peerID.String(),
				SentAtMs:     nowMS,
				Participant:  localPart,
				State: &pbv1.SessionState{
					SessionId:  snap.SessionId,
					GroupId:    rt.groupID,
					Version:    snap.Version,
					HostPeerId: snap.HostPeerId,
				},
			}); err != nil {
				m.logger.Debug("session heartbeat publish failed", "group_id", rt.groupID, "err", err)
			}
		}

		for _, leftPeer := range res.ParticipantsLeft {
			m.emit(&pbv1.WatchGroupSessionEvent{
				Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_PARTICIPANT_LEFT,
				GroupId:     rt.groupID,
				TimestampMs: nowMS,
				State:       snap,
				ActorPeerId: leftPeer,
			})
		}
		if res.HostChanged {
			m.emit(&pbv1.WatchGroupSessionEvent{
				Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_HOST_CHANGED,
				GroupId:     rt.groupID,
				TimestampMs: nowMS,
				State:       snap,
				ActorPeerId: res.NewHostPeerID,
			})
		}
	}
}

func (m *Manager) broadcastLeaveBestEffort(ctx context.Context, rt *roomRuntime) {
	nowMS := m.nowMS()
	rt.mu.Lock()
	sessionID := rt.room.Snapshot().SessionId
	localPart := m.localParticipant(rt.displayName, nowMS)
	rt.mu.Unlock()

	_ = m.publishFrame(ctx, rt, &pbv1.SessionEnvelope{
		GroupId:      rt.groupID,
		SessionId:    sessionID,
		Kind:         pbv1.SessionFrameKind_SESSION_FRAME_KIND_LEAVE,
		SenderPeerId: m.peerID.String(),
		SentAtMs:     nowMS,
		Participant:  localPart,
	})
}

func (m *Manager) publishFrame(ctx context.Context, rt *roomRuntime, env *pbv1.SessionEnvelope) error {
	if rt == nil || rt.topic == nil {
		return nil
	}
	wire, err := m.EncodeWireFrame(ctx, env)
	if err != nil {
		return err
	}
	return rt.topic.Publish(ctx, wire)
}

func (m *Manager) emit(ev *pbv1.WatchGroupSessionEvent) {
	if ev == nil {
		return
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, sub := range m.subscribers {
		if sub.groupID != "" && sub.groupID != ev.GroupId {
			continue
		}
		cloned := proto.Clone(ev).(*pbv1.WatchGroupSessionEvent)
		select {
		case sub.ch <- cloned:
		default:
			m.logger.Debug("dropping session event for slow watcher", "group_id", ev.GroupId)
		}
	}
}

func (m *Manager) localParticipant(displayName string, nowMS int64) *pbv1.SessionParticipant {
	return &pbv1.SessionParticipant{
		UserId:      m.identity.UserID(),
		PeerId:      m.peerID.String(),
		DeviceId:    m.identity.DeviceID(),
		DisplayName: displayName,
		LastSeenMs:  nowMS,
	}
}

func (m *Manager) verifyLocalMembership(ctx context.Context, group *storage.GroupRecord) error {
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC || group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return nil
	}
	ok, err := m.dir.IsGroupMember(ctx, group.GroupID, m.identity.UserID())
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: local user is not a member of group %s", ErrUnauthorizedPeer, group.GroupID)
	}
	return nil
}

func (m *Manager) nowMS() int64 {
	return m.clock().UTC().UnixMilli()
}

func peerIDFromEd25519Pub(raw []byte) (peer.ID, error) {
	if len(raw) != ed25519.PublicKeySize {
		return "", fmt.Errorf("invalid ed25519 pubkey length %d", len(raw))
	}
	pub, err := libp2pcrypto.UnmarshalEd25519PublicKey(raw)
	if err != nil {
		return "", err
	}
	return peer.IDFromPublicKey(pub)
}

func mergeResults(a, b MergeResult) MergeResult {
	out := MergeResult{
		StateChanged:       a.StateChanged || b.StateChanged,
		HostChanged:        a.HostChanged || b.HostChanged,
		NewHostPeerID:      b.NewHostPeerID,
		ParticipantsJoined: append(a.ParticipantsJoined, b.ParticipantsJoined...),
		ParticipantsLeft:   append(a.ParticipantsLeft, b.ParticipantsLeft...),
		BecameHost:         a.BecameHost || b.BecameHost,
		NeedsSyncReply:     a.NeedsSyncReply || b.NeedsSyncReply,
	}
	if out.NewHostPeerID == "" {
		out.NewHostPeerID = a.NewHostPeerID
	}
	return out
}
