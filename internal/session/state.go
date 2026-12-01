package session

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

var (
	// ErrNotHost is returned when a non-host participant attempts a host-only playback command.
	ErrNotHost = errors.New("session: only the current session host may execute this command")
	// ErrInvalidCommand is returned when a SessionCommand has missing or out-of-range arguments.
	ErrInvalidCommand = errors.New("session: invalid session command")
	// ErrSessionNotJoined is returned when operating on a group session that is not locally joined.
	ErrSessionNotJoined = errors.New("session: not joined to group session")
	// ErrUnauthorizedPeer is returned when an inbound frame fails membership, signature, or revocation checks.
	ErrUnauthorizedPeer = errors.New("session: unauthorized peer")
)

// RoomState holds the purely in-memory, deterministic LWW/CRDT state for a single group's
// ephemeral Listening Party. Callers must hold their room mutex before invoking methods.
type RoomState struct {
	state        *pbv1.SessionState
	participants map[string]*pbv1.SessionParticipant // keyed by libp2p peer_id
	leftAtMS     map[string]int64                    // peer_id -> explicit LEAVE timestamp (ms)
	localPeerID  string
}

// MergeResult summarizes observable transitions caused by merging a remote state, heartbeat,
// leave, or expiry sweep.
type MergeResult struct {
	StateChanged       bool
	HostChanged        bool
	NewHostPeerID      string
	ParticipantsJoined []string
	ParticipantsLeft   []string
	BecameHost         bool // true when localPeerID was newly elected host and bumped version
	NeedsSyncReply     bool // true when remote peer appears behind our state and should receive STATE_SYNC
}

// DeterministicSessionID returns the canonical ephemeral session ID for groupID.
func DeterministicSessionID(groupID string) string {
	return "session:" + groupID
}

// NewRoomState initializes a fresh ephemeral Listening Party room with the local peer as initial host.
func NewRoomState(groupID string, local *pbv1.SessionParticipant, nowMS int64) *RoomState {
	p := cloneParticipant(local)
	if p.LastSeenMs <= 0 {
		p.LastSeenMs = nowMS
	}
	rs := &RoomState{
		state: &pbv1.SessionState{
			SessionId:        DeterministicSessionID(groupID),
			GroupId:          groupID,
			HostPeerId:       p.PeerId,
			Version:          0,
			UpdatedAtMs:      nowMS,
			IsPlaying:        false,
			ReferenceWallMs:  nowMS,
			ReferencePosMs:   0,
			LastWriterPeerId: p.PeerId,
		},
		participants: map[string]*pbv1.SessionParticipant{
			p.PeerId: p,
		},
		leftAtMS:    make(map[string]int64),
		localPeerID: p.PeerId,
	}
	rs.rebuildParticipantsSlice()
	return rs
}

// Snapshot returns a deep protobuf clone of the current SessionState.
func (r *RoomState) Snapshot() *pbv1.SessionState {
	r.rebuildParticipantsSlice()
	return proto.Clone(r.state).(*pbv1.SessionState)
}

// Version returns the current LWW state version.
func (r *RoomState) Version() uint64 {
	return r.state.Version
}

// HostPeerID returns the current elected host libp2p PeerID.
func (r *RoomState) HostPeerID() string {
	return r.state.HostPeerId
}

// InterpolatedPositionMS calculates the deterministic playback offset at nowMS for drift correction.
func InterpolatedPositionMS(state *pbv1.SessionState, nowMS int64) int64 {
	if state == nil {
		return 0
	}
	pos := state.ReferencePosMs
	if pos < 0 {
		pos = 0
	}
	if state.IsPlaying {
		elapsed := nowMS - state.ReferenceWallMs
		if elapsed > 0 {
			pos += elapsed
		}
	}
	if state.ActiveTrack != nil && state.ActiveTrack.DurationMs > 0 && pos > state.ActiveTrack.DurationMs {
		pos = state.ActiveTrack.DurationMs
	}
	return pos
}

// InterpolatedPositionMS returns the current interpolated playback position in milliseconds.
func (r *RoomState) InterpolatedPositionMS(nowMS int64) int64 {
	return InterpolatedPositionMS(r.state, nowMS)
}

// IsHostCommand reports whether cmdType requires the sender to be the active session host.
func IsHostCommand(cmdType pbv1.SessionCommandType) bool {
	switch cmdType {
	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY,
		pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PAUSE,
		pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK,
		pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK,
		pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_NEXT,
		pbv1.SessionCommandType_SESSION_COMMAND_TYPE_TRANSFER_HOST:
		return true
	default:
		return false
	}
}

// ApplyCommand validates authorization and applies cmd to the room state, bumping version
// on state-mutating commands. REACTION commands are validated without mutating room state.
func (r *RoomState) ApplyCommand(
	actorPeerID string,
	actorUserID string,
	cmd *pbv1.SessionCommand,
	nowMS int64,
) (mutated bool, hostChanged bool, err error) {
	if cmd == nil || cmd.Type == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_UNSPECIFIED {
		return false, false, fmt.Errorf("%w: missing command type", ErrInvalidCommand)
	}
	if actorPeerID == "" {
		return false, false, fmt.Errorf("%w: missing actor peer_id", ErrInvalidCommand)
	}

	if cmd.Type == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION {
		if strings.TrimSpace(cmd.ReactionEmoji) == "" && strings.TrimSpace(cmd.ReactionText) == "" {
			return false, false, fmt.Errorf("%w: reaction requires emoji or text", ErrInvalidCommand)
		}
		return false, false, nil
	}

	if IsHostCommand(cmd.Type) && r.state.HostPeerId != "" && r.state.HostPeerId != actorPeerID {
		return false, false, fmt.Errorf("%w (current host=%s, actor=%s)", ErrNotHost, r.state.HostPeerId, actorPeerID)
	}

	switch cmd.Type {
	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY:
		pos := r.InterpolatedPositionMS(nowMS)
		if cmd.PositionMs > 0 {
			pos = clampPositionMS(cmd.PositionMs, r.state.ActiveTrack)
		}
		r.state.IsPlaying = true
		r.state.ReferencePosMs = pos
		r.state.ReferenceWallMs = nowMS

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PAUSE:
		pos := r.InterpolatedPositionMS(nowMS)
		if cmd.PositionMs > 0 {
			pos = clampPositionMS(cmd.PositionMs, r.state.ActiveTrack)
		}
		r.state.IsPlaying = false
		r.state.ReferencePosMs = pos
		r.state.ReferenceWallMs = nowMS

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK:
		if cmd.PositionMs < 0 {
			return false, false, fmt.Errorf("%w: negative seek position %d", ErrInvalidCommand, cmd.PositionMs)
		}
		r.state.ReferencePosMs = clampPositionMS(cmd.PositionMs, r.state.ActiveTrack)
		r.state.ReferenceWallMs = nowMS

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK:
		if err := validateTrackRef(cmd.Track); err != nil {
			return false, false, err
		}
		track := cloneTrackRef(cmd.Track)
		if track.GroupId == "" {
			track.GroupId = r.state.GroupId
		}
		if track.AddedByUserId == "" {
			track.AddedByUserId = actorUserID
		}
		r.state.ActiveTrack = track
		r.state.ReferencePosMs = clampPositionMS(maxInt64(cmd.PositionMs, 0), track)
		r.state.ReferenceWallMs = nowMS

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_ADD:
		if err := validateTrackRef(cmd.Track); err != nil {
			return false, false, err
		}
		track := cloneTrackRef(cmd.Track)
		if track.GroupId == "" {
			track.GroupId = r.state.GroupId
		}
		if track.AddedByUserId == "" {
			track.AddedByUserId = actorUserID
		}
		r.state.Queue = append(r.state.Queue, track)

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REMOVE:
		idx := int(cmd.QueueIndex)
		if idx < 0 || idx >= len(r.state.Queue) {
			return false, false, fmt.Errorf("%w: queue_index %d out of range [0, %d)", ErrInvalidCommand, idx, len(r.state.Queue))
		}
		r.state.Queue = append(r.state.Queue[:idx], r.state.Queue[idx+1:]...)

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REORDER:
		from := int(cmd.QueueIndex)
		to := int(cmd.TargetIndex)
		n := len(r.state.Queue)
		if from < 0 || from >= n || to < 0 || to >= n {
			return false, false, fmt.Errorf("%w: reorder indices (%d -> %d) out of range [0, %d)", ErrInvalidCommand, from, to, n)
		}
		if from != to {
			item := r.state.Queue[from]
			r.state.Queue = append(r.state.Queue[:from], r.state.Queue[from+1:]...)
			r.state.Queue = append(r.state.Queue[:to], append([]*pbv1.SessionTrackRef{item}, r.state.Queue[to:]...)...)
		}

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_NEXT:
		if len(r.state.Queue) == 0 {
			r.state.ActiveTrack = nil
			r.state.IsPlaying = false
			r.state.ReferencePosMs = 0
			r.state.ReferenceWallMs = nowMS
		} else {
			next := r.state.Queue[0]
			r.state.Queue = r.state.Queue[1:]
			r.state.ActiveTrack = next
			r.state.ReferencePosMs = 0
			r.state.ReferenceWallMs = nowMS
		}

	case pbv1.SessionCommandType_SESSION_COMMAND_TYPE_TRANSFER_HOST:
		target := strings.TrimSpace(cmd.TargetHostPeerId)
		if target == "" {
			return false, false, fmt.Errorf("%w: target_host_peer_id is required", ErrInvalidCommand)
		}
		if _, ok := r.participants[target]; !ok {
			return false, false, fmt.Errorf("%w: target host %s is not an active participant", ErrInvalidCommand, target)
		}
		if r.state.HostPeerId != target {
			r.state.HostPeerId = target
			hostChanged = true
		}

	default:
		return false, false, fmt.Errorf("%w: unsupported command type %s", ErrInvalidCommand, cmd.Type.String())
	}

	r.bumpVersion(actorPeerID, nowMS)
	r.rebuildParticipantsSlice()
	return true, hostChanged, nil
}

// MergeRemoteState applies LWW convergence for playback/queue/host state using the strict
// total order (version, updated_at_ms, last_writer_peer_id), while always CRDT-merging
// active participants by max(last_seen_ms).
func (r *RoomState) MergeRemoteState(remote *pbv1.SessionState, senderPeerID string, nowMS int64) MergeResult {
	var res MergeResult
	if remote == nil || remote.GroupId != r.state.GroupId {
		return res
	}

	// Always merge participants via max(last_seen_ms) CRDT regardless of LWW winner.
	for _, p := range remote.Participants {
		if joined := r.mergeParticipant(p); joined {
			res.ParticipantsJoined = append(res.ParticipantsJoined, p.PeerId)
		}
	}

	cmp := compareLWW(remote, r.state, senderPeerID)
	if cmp > 0 {
		prevHost := r.state.HostPeerId
		r.state.SessionId = remote.SessionId
		if r.state.SessionId == "" {
			r.state.SessionId = DeterministicSessionID(r.state.GroupId)
		}
		r.state.HostPeerId = remote.HostPeerId
		r.state.Version = remote.Version
		r.state.UpdatedAtMs = remote.UpdatedAtMs
		r.state.IsPlaying = remote.IsPlaying
		r.state.ReferenceWallMs = remote.ReferenceWallMs
		r.state.ReferencePosMs = remote.ReferencePosMs
		r.state.ActiveTrack = cloneTrackRef(remote.ActiveTrack)
		r.state.Queue = cloneTrackSlice(remote.Queue)
		writer := remote.LastWriterPeerId
		if writer == "" {
			writer = senderPeerID
		}
		r.state.LastWriterPeerId = writer
		res.StateChanged = true
		if prevHost != r.state.HostPeerId {
			res.HostChanged = true
			res.NewHostPeerID = r.state.HostPeerId
		}
	} else if cmp < 0 && r.state.Version > 0 {
		res.NeedsSyncReply = true
	}

	// If no commands have been issued yet (version == 0), deterministically settle on the
	// lowest active peer_id so simultaneous joiners never split-brain.
	if r.state.Version == 0 {
		elected := r.lowestActivePeerID()
		if elected != "" && elected != r.state.HostPeerId {
			r.state.HostPeerId = elected
			res.StateChanged = true
			res.HostChanged = true
			res.NewHostPeerID = elected
		}
	}

	r.rebuildParticipantsSlice()
	return res
}

// RecordHeartbeat updates a participant's presence timestamp and checks whether the peer
// is behind our current state version (requesting a STATE_SYNC catch-up reply).
func (r *RoomState) RecordHeartbeat(p *pbv1.SessionParticipant, remoteVersion uint64) MergeResult {
	var res MergeResult
	if p == nil || p.PeerId == "" {
		return res
	}
	if joined := r.mergeParticipant(p); joined {
		res.ParticipantsJoined = append(res.ParticipantsJoined, p.PeerId)
		res.StateChanged = true
	}

	if r.state.Version == 0 {
		elected := r.lowestActivePeerID()
		if elected != "" && elected != r.state.HostPeerId {
			r.state.HostPeerId = elected
			res.StateChanged = true
			res.HostChanged = true
			res.NewHostPeerID = elected
		}
	} else if remoteVersion < r.state.Version || len(res.ParticipantsJoined) > 0 {
		res.NeedsSyncReply = true
	}

	r.rebuildParticipantsSlice()
	return res
}

// TouchLocal updates the local participant's last_seen_ms timestamp.
func (r *RoomState) TouchLocal(nowMS int64) {
	if p, ok := r.participants[r.localPeerID]; ok {
		if nowMS > p.LastSeenMs {
			p.LastSeenMs = nowMS
		}
		r.rebuildParticipantsSlice()
	}
}

// HandleParticipantLeave removes peerID cleanly and triggers deterministic host handoff
// if the departing peer was the active host.
func (r *RoomState) HandleParticipantLeave(peerID string, sentAtMS int64, nowMS int64) MergeResult {
	var res MergeResult
	if peerID == "" {
		return res
	}
	if prevLeave, ok := r.leftAtMS[peerID]; ok && sentAtMS <= prevLeave {
		return res
	}
	r.leftAtMS[peerID] = sentAtMS

	if p, exists := r.participants[peerID]; exists {
		if sentAtMS >= p.LastSeenMs {
			delete(r.participants, peerID)
			res.ParticipantsLeft = append(res.ParticipantsLeft, peerID)
			res.StateChanged = true
		}
	}

	r.electHostIfMissing(&res, nowMS)
	r.rebuildParticipantsSlice()
	return res
}

// PruneExpired removes participants whose last_seen_ms exceeds ttlMS relative to nowMS
// (never pruning the local peer) and triggers deterministic host handoff if the host timed out.
func (r *RoomState) PruneExpired(nowMS int64, ttlMS int64) MergeResult {
	var res MergeResult
	if ttlMS <= 0 {
		return res
	}
	for pid, p := range r.participants {
		if pid == r.localPeerID {
			continue
		}
		if nowMS-p.LastSeenMs > ttlMS {
			delete(r.participants, pid)
			res.ParticipantsLeft = append(res.ParticipantsLeft, pid)
			res.StateChanged = true
		}
	}
	sort.Strings(res.ParticipantsLeft)
	r.electHostIfMissing(&res, nowMS)
	r.rebuildParticipantsSlice()
	return res
}

func (r *RoomState) electHostIfMissing(res *MergeResult, nowMS int64) {
	if r.state.HostPeerId != "" {
		if _, active := r.participants[r.state.HostPeerId]; active {
			return
		}
	}
	elected := r.lowestActivePeerID()
	if elected == r.state.HostPeerId {
		return
	}
	r.state.HostPeerId = elected
	res.StateChanged = true
	res.HostChanged = true
	res.NewHostPeerID = elected

	// When the local peer is deterministically elected as the new host, bump version
	// so its STATE_SYNC announcement supersedes the departed host's version cleanly.
	if elected != "" && elected == r.localPeerID {
		r.bumpVersion(r.localPeerID, nowMS)
		res.BecameHost = true
	}
}

func (r *RoomState) lowestActivePeerID() string {
	var best string
	for pid := range r.participants {
		if best == "" || pid < best {
			best = pid
		}
	}
	return best
}

func (r *RoomState) mergeParticipant(p *pbv1.SessionParticipant) (joined bool) {
	if p == nil || p.PeerId == "" {
		return false
	}
	if leftAt, hasLeft := r.leftAtMS[p.PeerId]; hasLeft && p.LastSeenMs <= leftAt {
		return false
	}
	existing, ok := r.participants[p.PeerId]
	if !ok {
		r.participants[p.PeerId] = cloneParticipant(p)
		return true
	}
	if p.LastSeenMs >= existing.LastSeenMs {
		existing.LastSeenMs = p.LastSeenMs
		if p.DisplayName != "" {
			existing.DisplayName = p.DisplayName
		}
		if p.UserId != "" {
			existing.UserId = p.UserId
		}
		if p.DeviceId != "" {
			existing.DeviceId = p.DeviceId
		}
	}
	return false
}

func (r *RoomState) bumpVersion(actorPeerID string, nowMS int64) {
	r.state.Version++
	if nowMS < r.state.UpdatedAtMs {
		nowMS = r.state.UpdatedAtMs
	}
	r.state.UpdatedAtMs = nowMS
	r.state.LastWriterPeerId = actorPeerID
}

func (r *RoomState) rebuildParticipantsSlice() {
	ids := make([]string, 0, len(r.participants))
	for pid := range r.participants {
		ids = append(ids, pid)
	}
	sort.Strings(ids)
	out := make([]*pbv1.SessionParticipant, 0, len(ids))
	for _, pid := range ids {
		out = append(out, cloneParticipant(r.participants[pid]))
	}
	r.state.Participants = out
}

// compareLWW compares candidate against current using the strict total order:
//  1. higher version wins
//  2. higher updated_at_ms wins
//  3. lexicographically lower last_writer_peer_id wins (deterministic tie-breaker)
func compareLWW(candidate, current *pbv1.SessionState, candidateFallbackPeer string) int {
	if candidate.Version != current.Version {
		if candidate.Version > current.Version {
			return 1
		}
		return -1
	}
	if candidate.UpdatedAtMs != current.UpdatedAtMs {
		if candidate.UpdatedAtMs > current.UpdatedAtMs {
			return 1
		}
		return -1
	}
	candWriter := candidate.LastWriterPeerId
	if candWriter == "" {
		candWriter = candidateFallbackPeer
	}
	curWriter := current.LastWriterPeerId
	if curWriter == "" {
		curWriter = current.HostPeerId
	}
	if candWriter == curWriter {
		return 0
	}
	// Lexicographically lower non-empty peer_id wins deterministically.
	if candWriter == "" {
		return -1
	}
	if curWriter == "" {
		return 1
	}
	if candWriter < curWriter {
		return 1
	}
	return -1
}

func validateTrackRef(t *pbv1.SessionTrackRef) error {
	if t == nil {
		return fmt.Errorf("%w: track reference is required", ErrInvalidCommand)
	}
	if len(t.PiecesRoot) == 0 && strings.TrimSpace(t.ManifestId) == "" && strings.TrimSpace(t.Title) == "" {
		return fmt.Errorf("%w: track requires pieces_root, manifest_id, or title", ErrInvalidCommand)
	}
	return nil
}

func clampPositionMS(posMS int64, track *pbv1.SessionTrackRef) int64 {
	if posMS < 0 {
		posMS = 0
	}
	if track != nil && track.DurationMs > 0 && posMS > track.DurationMs {
		return track.DurationMs
	}
	return posMS
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func cloneParticipant(p *pbv1.SessionParticipant) *pbv1.SessionParticipant {
	if p == nil {
		return nil
	}
	return proto.Clone(p).(*pbv1.SessionParticipant)
}

func cloneTrackRef(t *pbv1.SessionTrackRef) *pbv1.SessionTrackRef {
	if t == nil {
		return nil
	}
	return proto.Clone(t).(*pbv1.SessionTrackRef)
}

func cloneTrackSlice(in []*pbv1.SessionTrackRef) []*pbv1.SessionTrackRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]*pbv1.SessionTrackRef, len(in))
	for i, t := range in {
		out[i] = cloneTrackRef(t)
	}
	return out
}
