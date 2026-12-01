package session

import (
	"errors"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func makeParticipant(peerID, userID, name string, seenMS int64) *pbv1.SessionParticipant {
	return &pbv1.SessionParticipant{
		UserId:      userID,
		PeerId:      peerID,
		DeviceId:    "dev-" + peerID,
		DisplayName: name,
		LastSeenMs:  seenMS,
	}
}

func makeTrack(title string, durMS int64) *pbv1.SessionTrackRef {
	return &pbv1.SessionTrackRef{
		GroupId:    "grp-1",
		ManifestId: "m-" + title,
		PiecesRoot: make([]byte, 32),
		Title:      title,
		Artist:     "Miles Davis",
		Album:      "Kind of Blue",
		DurationMs: durMS,
	}
}

func TestRoomState_LWWConvergenceOutOfOrderAndTieBreak(t *testing.T) {
	pA := makeParticipant("peer-a", "user-a", "Alice", 1000)
	pB := makeParticipant("peer-b", "user-b", "Bob", 1000)

	room1 := NewRoomState("grp-1", pA, 1000)
	room2 := NewRoomState("grp-1", pB, 1000)

	// Older v1 and newer v3 states arrive out-of-order (v3 first, then stale v1).
	stateV1 := &pbv1.SessionState{
		SessionId:        DeterministicSessionID("grp-1"),
		GroupId:          "grp-1",
		HostPeerId:       "peer-a",
		Version:          1,
		UpdatedAtMs:      1100,
		IsPlaying:        false,
		ReferenceWallMs:  1100,
		ReferencePosMs:   5000,
		ActiveTrack:      makeTrack("Track-1", 180000),
		Participants:     []*pbv1.SessionParticipant{pA},
		LastWriterPeerId: "peer-a",
	}
	stateV3 := &pbv1.SessionState{
		SessionId:        DeterministicSessionID("grp-1"),
		GroupId:          "grp-1",
		HostPeerId:       "peer-a",
		Version:          3,
		UpdatedAtMs:      1300,
		IsPlaying:        true,
		ReferenceWallMs:  1300,
		ReferencePosMs:   42000,
		ActiveTrack:      makeTrack("Track-3", 200000),
		Participants:     []*pbv1.SessionParticipant{pA, pB},
		LastWriterPeerId: "peer-a",
	}

	res := room1.MergeRemoteState(stateV3, "peer-a", 1400)
	if !res.StateChanged || room1.Version() != 3 || room1.Snapshot().ActiveTrack.Title != "Track-3" {
		t.Fatalf("expected v3 adoption, got res=%+v state=%+v", res, room1.Snapshot())
	}

	// Out-of-order stale v1 must NOT overwrite v3, and should ask for sync reply.
	staleRes := room1.MergeRemoteState(stateV1, "peer-a", 1450)
	if staleRes.StateChanged || room1.Version() != 3 || !staleRes.NeedsSyncReply {
		t.Fatalf("stale v1 should be rejected with NeedsSyncReply=true, got res=%+v ver=%d", staleRes, room1.Version())
	}

	// Equal version + equal updated_at_ms tie-break: lexicographically lower peer_id wins deterministically
	// regardless of arrival order across rooms.
	tieA := &pbv1.SessionState{
		SessionId:        DeterministicSessionID("grp-1"),
		GroupId:          "grp-1",
		HostPeerId:       "peer-a",
		Version:          4,
		UpdatedAtMs:      2000,
		IsPlaying:        true,
		ReferenceWallMs:  2000,
		ReferencePosMs:   10000,
		ActiveTrack:      makeTrack("Winner-PeerA", 200000),
		Participants:     []*pbv1.SessionParticipant{pA, pB},
		LastWriterPeerId: "peer-a",
	}
	tieB := &pbv1.SessionState{
		SessionId:        DeterministicSessionID("grp-1"),
		GroupId:          "grp-1",
		HostPeerId:       "peer-a",
		Version:          4,
		UpdatedAtMs:      2000,
		IsPlaying:        false,
		ReferenceWallMs:  2000,
		ReferencePosMs:   99000,
		ActiveTrack:      makeTrack("Loser-PeerB", 200000),
		Participants:     []*pbv1.SessionParticipant{pA, pB},
		LastWriterPeerId: "peer-b",
	}

	// Room 1 sees tieA then tieB; Room 2 sees tieB then tieA. Both must converge identically to tieA.
	room1.MergeRemoteState(tieA, "peer-a", 2050)
	room1.MergeRemoteState(tieB, "peer-b", 2060)

	room2.MergeRemoteState(tieB, "peer-b", 2050)
	room2.MergeRemoteState(tieA, "peer-a", 2060)

	s1, s2 := room1.Snapshot(), room2.Snapshot()
	if s1.ActiveTrack.Title != "Winner-PeerA" || s2.ActiveTrack.Title != "Winner-PeerA" {
		t.Fatalf("deterministic tie-break failed: room1=%q room2=%q", s1.ActiveTrack.Title, s2.ActiveTrack.Title)
	}
	if s1.ReferencePosMs != s2.ReferencePosMs || s1.IsPlaying != s2.IsPlaying {
		t.Fatalf("rooms diverged after tie-break: s1=%+v s2=%+v", s1, s2)
	}
}

func TestRoomState_PlaybackInterpolationAndQueueOperations(t *testing.T) {
	pA := makeParticipant("peer-a", "user-a", "Alice", 1000)
	pB := makeParticipant("peer-b", "user-b", "Bob", 1000)
	room := NewRoomState("grp-1", pA, 1000)
	room.RecordHeartbeat(pB, 0)

	// Host sets track and starts playback at t=2000ms.
	if _, _, err := room.ApplyCommand("peer-a", "user-a", &pbv1.SessionCommand{
		Type:  pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK,
		Track: makeTrack("So What", 100000),
	}, 2000); err != nil {
		t.Fatalf("SET_TRACK: %v", err)
	}
	if _, _, err := room.ApplyCommand("peer-a", "user-a", &pbv1.SessionCommand{
		Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY,
	}, 2000); err != nil {
		t.Fatalf("PLAY: %v", err)
	}

	// Interpolate 15.5s later -> 15500ms; clamp past duration -> 100000ms.
	if got := room.InterpolatedPositionMS(17500); got != 15500 {
		t.Fatalf("interpolated playing pos=%d, want 15500", got)
	}
	if got := room.InterpolatedPositionMS(250000); got != 100000 {
		t.Fatalf("clamped pos=%d, want 100000", got)
	}

	// Non-host cannot execute host-only SEEK.
	if _, _, err := room.ApplyCommand("peer-b", "user-b", &pbv1.SessionCommand{
		Type:       pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK,
		PositionMs: 30000,
	}, 18000); !errors.Is(err, ErrNotHost) {
		t.Fatalf("expected ErrNotHost for non-host SEEK, got %v", err)
	}

	// Host seeks to 30000ms at t=18000ms, then pauses at t=23000ms (interpolated 35000ms).
	if _, _, err := room.ApplyCommand("peer-a", "user-a", &pbv1.SessionCommand{
		Type:       pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK,
		PositionMs: 30000,
	}, 18000); err != nil {
		t.Fatalf("SEEK: %v", err)
	}
	if _, _, err := room.ApplyCommand("peer-a", "user-a", &pbv1.SessionCommand{
		Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PAUSE,
	}, 23000); err != nil {
		t.Fatalf("PAUSE: %v", err)
	}
	if got := room.InterpolatedPositionMS(99000); got != 35000 {
		t.Fatalf("paused pos=%d, want frozen 35000", got)
	}

	// Non-host Peer B performs collaborative queue operations (ADD, ADD, REORDER, REMOVE).
	for _, title := range []string{"Blue in Green", "All Blues", "Flamenco Sketches"} {
		if _, _, err := room.ApplyCommand("peer-b", "user-b", &pbv1.SessionCommand{
			Type:  pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_ADD,
			Track: makeTrack(title, 200000),
		}, 24000); err != nil {
			t.Fatalf("QUEUE_ADD %s: %v", title, err)
		}
	}
	if _, _, err := room.ApplyCommand("peer-b", "user-b", &pbv1.SessionCommand{
		Type:        pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REORDER,
		QueueIndex:  2,
		TargetIndex: 0,
	}, 25000); err != nil {
		t.Fatalf("QUEUE_REORDER: %v", err)
	}
	if _, _, err := room.ApplyCommand("peer-b", "user-b", &pbv1.SessionCommand{
		Type:       pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REMOVE,
		QueueIndex: 2,
	}, 26000); err != nil {
		t.Fatalf("QUEUE_REMOVE: %v", err)
	}

	snap := room.Snapshot()
	if len(snap.Queue) != 2 || snap.Queue[0].Title != "Flamenco Sketches" || snap.Queue[1].Title != "Blue in Green" {
		t.Fatalf("unexpected queue after reorder+remove: %+v", snap.Queue)
	}
	if snap.Queue[0].AddedByUserId != "user-b" {
		t.Fatalf("expected added_by_user_id=user-b, got %q", snap.Queue[0].AddedByUserId)
	}

	// Host advances to next track in queue.
	if _, _, err := room.ApplyCommand("peer-a", "user-a", &pbv1.SessionCommand{
		Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_NEXT,
	}, 27000); err != nil {
		t.Fatalf("QUEUE_NEXT: %v", err)
	}
	snap = room.Snapshot()
	if snap.ActiveTrack.Title != "Flamenco Sketches" || len(snap.Queue) != 1 || snap.ReferencePosMs != 0 {
		t.Fatalf("unexpected state after QUEUE_NEXT: active=%+v queue_len=%d pos=%d", snap.ActiveTrack, len(snap.Queue), snap.ReferencePosMs)
	}

	// REACTION does not mutate state version.
	verBefore := room.Version()
	mutated, _, err := room.ApplyCommand("peer-b", "user-b", &pbv1.SessionCommand{
		Type:          pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION,
		ReactionEmoji: "fire",
		ReactionText:  "great solo!",
	}, 28000)
	if err != nil || mutated || room.Version() != verBefore {
		t.Fatalf("REACTION should not mutate version: err=%v mutated=%v ver=%d->%d", err, mutated, verBefore, room.Version())
	}
}

func TestRoomState_DeterministicHostHandoffLeaveAndExpiry(t *testing.T) {
	// 3 peers: peer-a (host), peer-b, peer-c.
	pA := makeParticipant("peer-a", "user-a", "Alice", 1000)
	pB := makeParticipant("peer-b", "user-b", "Bob", 1000)
	pC := makeParticipant("peer-c", "user-c", "Carol", 1000)

	roomB := NewRoomState("grp-1", pB, 1000)
	roomC := NewRoomState("grp-1", pC, 1000)

	// Sync initial host=peer-a at v1 on both B and C.
	initState := &pbv1.SessionState{
		SessionId:        DeterministicSessionID("grp-1"),
		GroupId:          "grp-1",
		HostPeerId:       "peer-a",
		Version:          1,
		UpdatedAtMs:      1100,
		Participants:     []*pbv1.SessionParticipant{pA, pB, pC},
		LastWriterPeerId: "peer-a",
	}
	roomB.MergeRemoteState(initState, "peer-a", 1200)
	roomC.MergeRemoteState(initState, "peer-a", 1200)

	// 1. Clean LEAVE by Host A -> deterministic election selects lowest active peer_id ("peer-b") on both B and C.
	resB := roomB.HandleParticipantLeave("peer-a", 1500, 1500)
	resC := roomC.HandleParticipantLeave("peer-a", 1500, 1500)

	if !resB.HostChanged || resB.NewHostPeerID != "peer-b" || !resB.BecameHost {
		t.Fatalf("expected peer-b to become host, got %+v", resB)
	}
	if !resC.HostChanged || resC.NewHostPeerID != "peer-b" || resC.BecameHost {
		t.Fatalf("expected peer-c to observe peer-b as host, got %+v", resC)
	}
	if roomB.Version() != 2 {
		t.Fatalf("expected newly elected host peer-b to bump version to 2, got %d", roomB.Version())
	}

	// Sync peer-b's host announcement into roomC.
	roomC.MergeRemoteState(roomB.Snapshot(), "peer-b", 1600)
	if roomC.HostPeerID() != "peer-b" || roomC.Version() != 2 {
		t.Fatalf("roomC did not converge to peer-b v2: host=%s ver=%d", roomC.HostPeerID(), roomC.Version())
	}

	// 2. Heartbeat TTL expiry of peer-b -> peer-c deterministically becomes host.
	roomC.TouchLocal(20000)
	expRes := roomC.PruneExpired(20000, 5000)
	if !expRes.HostChanged || expRes.NewHostPeerID != "peer-c" || !expRes.BecameHost {
		t.Fatalf("expected peer-c to become host on TTL expiry, got %+v", expRes)
	}
	if _, _, err := roomC.ApplyCommand("peer-c", "user-c", &pbv1.SessionCommand{
		Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY,
	}, 20100); err != nil {
		t.Fatalf("newly elected host peer-c should execute PLAY: %v", err)
	}
}
