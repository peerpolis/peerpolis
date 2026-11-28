package control

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type testNode struct {
	dataDir    string
	passphrase []byte
	identity   *ppcrypto.Identity
	db         *storage.DB
	repo       *storage.Repository
	host       *Host
	groups     *GroupManager
}

func startTestNode(t *testing.T, dataDir string, deviceName string, seedIdentity *ppcrypto.Identity, autoSelf bool) *testNode {
	t.Helper()
	ctx := context.Background()
	passphrase := []byte("test-passphrase-m1")
	paths, err := config.ResolvePaths(dataDir)
	if err != nil {
		t.Fatalf("ResolvePaths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}

	now := time.Now().UTC()
	var id *ppcrypto.Identity
	if _, err := os.Stat(paths.UserKeyPath); err == nil {
		id, err = ppcrypto.LoadIdentityFiles(paths.UserKeyPath, paths.NodeKeyPath, paths.DeviceCertPath, passphrase, now)
		if err != nil {
			t.Fatalf("LoadIdentityFiles: %v", err)
		}
	} else {
		if seedIdentity != nil {
			id = seedIdentity
		} else {
			id, err = ppcrypto.GenerateIdentity(deviceName, now, 0)
			if err != nil {
				t.Fatalf("GenerateIdentity: %v", err)
			}
		}
		if err := ppcrypto.SaveIdentityFiles(paths.UserKeyPath, paths.NodeKeyPath, paths.DeviceCertPath, id, passphrase); err != nil {
			t.Fatalf("SaveIdentityFiles: %v", err)
		}
	}

	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	repo := storage.NewRepository(db)

	h, err := NewHost(ctx, id, HostConfig{
		ListenAddrs: []string{
			"/ip4/127.0.0.1/udp/0/quic-v1",
			"/ip4/127.0.0.1/tcp/0",
		},
		EnableMDNS: false,
		EnableDHT:  false,
		EnableNAT:  false,
	})
	if err != nil {
		_ = db.Close(context.Background())
		t.Fatalf("NewHost: %v", err)
	}

	gm, err := NewGroupManager(ctx, h, repo, GroupManagerConfig{
		AutoEnsureSelfGroup: autoSelf,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		t.Fatalf("NewGroupManager: %v", err)
	}

	return &testNode{
		dataDir:    dataDir,
		passphrase: passphrase,
		identity:   id,
		db:         db,
		repo:       repo,
		host:       h,
		groups:     gm,
	}
}

func (n *testNode) stop(t *testing.T) {
	t.Helper()
	if n.groups != nil {
		if err := n.groups.Close(); err != nil {
			t.Errorf("close group manager: %v", err)
		}
		n.groups = nil
	}
	if n.host != nil {
		if err := n.host.Close(); err != nil {
			t.Errorf("close host: %v", err)
		}
		n.host = nil
	}
	if n.db != nil {
		if err := n.db.Close(context.Background()); err != nil {
			t.Errorf("close db: %v", err)
		}
		n.db = nil
	}
}

type sqlEventSnapshot struct {
	EventID      string
	GroupID      string
	KeyEpoch     uint64
	AuthorUserID string
	EventType    string
	Timestamp    int64
	RawProtobuf  []byte
	IsHead       int
}

func snapshotGroupEventsSQL(t *testing.T, db *storage.DB, groupID string) []sqlEventSnapshot {
	t.Helper()
	rows, err := db.SQL().QueryContext(
		context.Background(),
		`SELECT event_id, group_id, key_epoch, author_user_id, event_type, timestamp, raw_protobuf, is_head
		 FROM group_events WHERE group_id = ? ORDER BY event_id ASC`,
		groupID,
	)
	if err != nil {
		t.Fatalf("query group_events: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var out []sqlEventSnapshot
	for rows.Next() {
		var s sqlEventSnapshot
		if err := rows.Scan(&s.EventID, &s.GroupID, &s.KeyEpoch, &s.AuthorUserID, &s.EventType, &s.Timestamp, &s.RawProtobuf, &s.IsHead); err != nil {
			t.Fatalf("scan group_events: %v", err)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate group_events: %v", err)
	}
	return out
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestMilestone1OfflineCatchUpAndSQLiteConvergence proves the Milestone 1 exit gate from SPEC.md Section 8:
// Node A & Node B form an encrypted private group, Node B stops cleanly, Node A emits 5 sequential
// GroupEvents, Node B restarts from persisted SQLite/identity state, reconnects, syncs via
// /peerpolis/sync/1.0.0, and reaches deterministic SQLite convergence.
func TestMilestone1OfflineCatchUpAndSQLiteConvergence(t *testing.T) {
	ctx := context.Background()
	dirA := filepath.Join(t.TempDir(), "nodeA")
	dirB := filepath.Join(t.TempDir(), "nodeB")

	nodeA := startTestNode(t, dirA, "node-a", nil, false)
	defer nodeA.stop(t)

	nodeB := startTestNode(t, dirB, "node-b", nil, false)

	// 1. Node A creates an encrypted private group and generates a signed invite token.
	created, err := nodeA.groups.CreateGroup(ctx, "Jazz Collective", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		nodeB.stop(t)
		t.Fatalf("Node A CreateGroup: %v", err)
	}
	groupID := created.GroupId

	inviteToken, _, err := nodeA.groups.CreateInvite(ctx, groupID, time.Hour)
	if err != nil {
		nodeB.stop(t)
		t.Fatalf("Node A CreateInvite: %v", err)
	}

	// 2. Node B redeems the invite, connects to Node A, and catches up initial state.
	joined, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(inviteToken))
	if err != nil {
		nodeB.stop(t)
		t.Fatalf("Node B JoinGroupWithInvite: %v", err)
	}
	if joined.GroupId != groupID {
		nodeB.stop(t)
		t.Fatalf("joined group_id = %q, want %q", joined.GroupId, groupID)
	}

	// Ensure initial SQLite state (genesis + joiner MEMBER_UPDATE) converged before live GossipSub check.
	waitUntil(t, 5*time.Second, "initial SQLite convergence after join", func() bool {
		snapA := snapshotGroupEventsSQL(t, nodeA.db, groupID)
		snapB := snapshotGroupEventsSQL(t, nodeB.db, groupID)
		return len(snapA) >= 2 && reflect.DeepEqual(snapA, snapB)
	})

	// Wait for GossipSub mesh to form between Node A and Node B and verify live encrypted propagation.
	waitUntil(t, 5*time.Second, "gossipsub mesh between A and B", func() bool {
		peersA, _ := nodeA.groups.ActiveGroupPeers(ctx, groupID)
		peersB, _ := nodeB.groups.ActiveGroupPeers(ctx, groupID)
		return len(peersA) >= 1 && len(peersB) >= 1
	})

	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	evChB, err := nodeB.groups.SubscribeEvents(subCtx, groupID)
	if err != nil {
		nodeB.stop(t)
		t.Fatalf("Node B SubscribeEvents: %v", err)
	}

	liveEv, err := nodeA.groups.PublishEvent(ctx, groupID, "LIVE_PING", []byte("hello-gossipsub"))
	if err != nil {
		nodeB.stop(t)
		t.Fatalf("Node A PublishEvent live: %v", err)
	}

	liveDeadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-evChB:
			if got.EventId == liveEv.EventId {
				goto gotLiveEvent
			}
		case <-liveDeadline:
			evA, _ := nodeA.repo.ListGroupEvents(ctx, groupID, false, 0)
			evB, _ := nodeB.repo.ListGroupEvents(ctx, groupID, false, 0)
			peersA, _ := nodeA.groups.ActiveGroupPeers(ctx, groupID)
			peersB, _ := nodeB.groups.ActiveGroupPeers(ctx, groupID)
			nodeB.stop(t)
			t.Fatalf("timed out waiting for live GossipSub event %s on Node B (evA=%d evB=%d peersA=%v peersB=%v)", liveEv.EventId, len(evA), len(evB), peersA, peersB)
		}
	}
gotLiveEvent:

	// Ensure pre-offline SQLite state matches before taking Node B offline.
	waitUntil(t, 5*time.Second, "pre-offline SQLite convergence", func() bool {
		return reflect.DeepEqual(snapshotGroupEventsSQL(t, nodeA.db, groupID), snapshotGroupEventsSQL(t, nodeB.db, groupID))
	})

	// 3. Cleanly stop Node B (full shutdown + SQLite WAL checkpoint).
	subCancel()
	nodeBPeerIDBefore := nodeB.host.PeerID()
	nodeBUserIDBefore := nodeB.identity.UserID()
	nodeB.stop(t)

	// 4. While Node B is offline, Node A emits 5 sequential GroupEvents.
	var lastEmitted *pbv1.GroupEvent
	for i := 1; i <= 5; i++ {
		ev, err := nodeA.groups.PublishEvent(ctx, groupID, "OFFLINE_SEQ", []byte(fmt.Sprintf("offline-event-%d", i)))
		if err != nil {
			t.Fatalf("Node A PublishEvent #%d: %v", i, err)
		}
		if lastEmitted != nil {
			if len(ev.ParentEventIds) != 1 || ev.ParentEventIds[0] != lastEmitted.EventId {
				t.Fatalf("event #%d parents = %v, want [%s]", i, ev.ParentEventIds, lastEmitted.EventId)
			}
		}
		lastEmitted = ev
	}

	// 5. Restart Node B from the exact same persisted data directory and reconnect to Node A.
	nodeB = startTestNode(t, dirB, "node-b", nil, false)
	defer nodeB.stop(t)

	if nodeB.identity.UserID() != nodeBUserIDBefore {
		t.Fatalf("restarted Node B UserID changed: got %q, want %q", nodeB.identity.UserID(), nodeBUserIDBefore)
	}
	if nodeB.host.PeerID() != nodeBPeerIDBefore {
		t.Fatalf("restarted Node B PeerID changed: got %q, want %q", nodeB.host.PeerID(), nodeBPeerIDBefore)
	}

	// Reconnect to Node A; onPeerConnected triggers automatic /peerpolis/sync/1.0.0 catch-up.
	connected := false
	for _, addr := range nodeA.host.FullAddrs() {
		if _, err := nodeB.host.ConnectMultiaddr(ctx, addr); err == nil {
			connected = true
			break
		}
	}
	if !connected {
		t.Fatal("restarted Node B failed to reconnect to Node A")
	}

	// 6. Verify deterministic SQLite convergence across Node A and Node B.
	waitUntil(t, 10*time.Second, "post-restart SQLite convergence via /peerpolis/sync/1.0.0", func() bool {
		snapA := snapshotGroupEventsSQL(t, nodeA.db, groupID)
		snapB := snapshotGroupEventsSQL(t, nodeB.db, groupID)
		return reflect.DeepEqual(snapA, snapB)
	})

	snapA := snapshotGroupEventsSQL(t, nodeA.db, groupID)
	snapB := snapshotGroupEventsSQL(t, nodeB.db, groupID)
	if !reflect.DeepEqual(snapA, snapB) {
		t.Fatalf("SQLite snapshots diverged:\nA=%+v\nB=%+v", snapA, snapB)
	}

	// Confirm exactly one head (lastEmitted) has is_head = 1, and all prior events have is_head = 0.
	headsA, err := nodeA.repo.GetGroupHeadEventIDs(ctx, groupID)
	if err != nil {
		t.Fatalf("Node A GetGroupHeadEventIDs: %v", err)
	}
	headsB, err := nodeB.repo.GetGroupHeadEventIDs(ctx, groupID)
	if err != nil {
		t.Fatalf("Node B GetGroupHeadEventIDs: %v", err)
	}
	wantHeads := []string{lastEmitted.EventId}
	if !reflect.DeepEqual(headsA, wantHeads) || !reflect.DeepEqual(headsB, wantHeads) {
		t.Fatalf("DAG heads mismatch: A=%v B=%v want=%v", headsA, headsB, wantHeads)
	}
}

// TestTier0SelfGroupAutoAuth verifies automatic Tier 0 (Self-Group) authentication between two
// devices sharing the same UserKey (with distinct NodeKeys and signed DeviceCertificates),
// while rejecting a third peer with a different UserKey.
func TestTier0SelfGroupAutoAuth(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	deviceAIdentity, err := ppcrypto.GenerateIdentity("alice-laptop", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity deviceA: %v", err)
	}
	deviceBIdentity, err := deviceAIdentity.DeriveDeviceIdentity("alice-nas", now, 0)
	if err != nil {
		t.Fatalf("DeriveDeviceIdentity deviceB: %v", err)
	}

	nodeA := startTestNode(t, filepath.Join(t.TempDir(), "devA"), "alice-laptop", deviceAIdentity, true)
	defer nodeA.stop(t)

	nodeB := startTestNode(t, filepath.Join(t.TempDir(), "devB"), "alice-nas", deviceBIdentity, true)
	defer nodeB.stop(t)

	nodeC := startTestNode(t, filepath.Join(t.TempDir(), "mallory"), "mallory-box", nil, true)
	defer nodeC.stop(t)

	selfGroupIDA, err := deviceAIdentity.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID A: %v", err)
	}
	selfGroupIDB, err := deviceBIdentity.SelfGroupID()
	if err != nil {
		t.Fatalf("SelfGroupID B: %v", err)
	}
	if selfGroupIDA != selfGroupIDB {
		t.Fatalf("Tier 0 SelfGroupID mismatch: A=%q B=%q", selfGroupIDA, selfGroupIDB)
	}

	// Publish 2 personal backup/sync events on Device A without any manual invite token.
	if _, err := nodeA.groups.PublishEvent(ctx, selfGroupIDA, "SELF_BACKUP_META", []byte("doc-1")); err != nil {
		t.Fatalf("PublishEvent 1: %v", err)
	}
	if _, err := nodeA.groups.PublishEvent(ctx, selfGroupIDA, "SELF_BACKUP_META", []byte("doc-2")); err != nil {
		t.Fatalf("PublishEvent 2: %v", err)
	}

	// Connect Device B to Device A -> Tier 0 DeviceCertificates auto-authenticate and sync.
	if _, err := nodeB.host.ConnectMultiaddr(ctx, nodeA.host.FullAddrs()[0]); err != nil {
		t.Fatalf("Device B connect to Device A: %v", err)
	}

	waitUntil(t, 10*time.Second, "Tier 0 Self-Group sync between Device A and Device B", func() bool {
		snapA := snapshotGroupEventsSQL(t, nodeA.db, selfGroupIDA)
		snapB := snapshotGroupEventsSQL(t, nodeB.db, selfGroupIDA)
		return len(snapA) == 2 && reflect.DeepEqual(snapA, snapB)
	})

	// Mallory (different UserKey) attempts to sync Device A's Tier 0 group even if she somehow
	// forged a local SQLite row with Alice's SelfGroupID and SelfGroupSecret: DeviceCertificate
	// UserPubKey verification MUST still reject her.
	aliceSelfSecret, err := deviceAIdentity.DeriveSelfGroupSecret()
	if err != nil {
		t.Fatalf("DeriveSelfGroupSecret: %v", err)
	}
	if err := nodeC.repo.EnsureGroup(ctx, storage.GroupRecord{
		GroupID:     selfGroupIDA,
		Name:        "Stolen Tier0",
		Tier:        pbv1.GroupTier_GROUP_TIER_SELF,
		KeyEpoch:    1,
		GroupSecret: aliceSelfSecret,
		CreatedAt:   now.Unix(),
	}); err != nil {
		t.Fatalf("inject stolen group into Mallory: %v", err)
	}
	if _, err := nodeC.host.ConnectMultiaddr(ctx, nodeA.host.FullAddrs()[0]); err != nil {
		t.Fatalf("Mallory connect to Device A: %v", err)
	}
	if err := nodeC.groups.SyncGroupWithPeer(ctx, selfGroupIDA, nodeA.host.PeerID()); err == nil {
		t.Fatal("expected Device A to reject Tier 0 sync from peer with different UserKey")
	}
	if countC, err := nodeC.repo.CountGroupEvents(ctx, selfGroupIDA); err != nil || countC != 0 {
		t.Fatalf("Mallory should have 0 events for Alice's Tier 0 group, got %d (err=%v)", countC, err)
	}
}

// TestSyncRejectsTamperedWrongEpochAndInvalidSignature verifies that /peerpolis/sync/1.0.0
// strictly rejects tampered envelopes, wrong key_epoch values, and forged GroupEvent signatures.
func TestSyncRejectsTamperedWrongEpochAndInvalidSignature(t *testing.T) {
	ctx := context.Background()

	nodeA := startTestNode(t, filepath.Join(t.TempDir(), "nodeA"), "node-a", nil, false)
	defer nodeA.stop(t)

	nodeB := startTestNode(t, filepath.Join(t.TempDir(), "nodeB"), "node-b", nil, false)
	defer nodeB.stop(t)

	created, err := nodeA.groups.CreateGroup(ctx, "Strict Sync Group", pbv1.GroupTier_GROUP_TIER_PRIVATE, 0)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupA, err := nodeA.repo.GetGroup(ctx, created.GroupId)
	if err != nil {
		t.Fatalf("GetGroup: %v", err)
	}

	if _, err := nodeB.host.ConnectMultiaddr(ctx, nodeA.host.FullAddrs()[0]); err != nil {
		t.Fatalf("connect B->A: %v", err)
	}

	// Case 1: Tampered EncryptedGroupEnvelope on sync stream -> Node A rejects and resets stream.
	s1, err := nodeB.host.Raw().NewStream(ctx, nodeA.host.PeerID(), SyncProtocolID)
	if err != nil {
		t.Fatalf("NewStream 1: %v", err)
	}
	tamperedEnv, err := ppcrypto.SealGroupEnvelope(groupA.GroupID, groupA.KeyEpoch, groupA.GroupSecret, []byte(`{"k":"hello"}`))
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}
	tamperedEnv.Ciphertext[0] ^= 0xFF
	_ = writeEnvelopeFrame(s1, tamperedEnv)
	buf := make([]byte, 16)
	if n, err := s1.Read(buf); err == nil && n > 0 {
		t.Fatalf("expected Node A to reject tampered hello envelope, read %d bytes", n)
	}
	_ = s1.Close()

	// Case 2: Wrong key_epoch on sync stream -> Node A rejects.
	s2, err := nodeB.host.Raw().NewStream(ctx, nodeA.host.PeerID(), SyncProtocolID)
	if err != nil {
		t.Fatalf("NewStream 2: %v", err)
	}
	wrongEpochEnv, err := ppcrypto.SealGroupEnvelope(groupA.GroupID, groupA.KeyEpoch+99, groupA.GroupSecret, []byte(`{"k":"hello"}`))
	if err != nil {
		t.Fatalf("SealGroupEnvelope wrong epoch: %v", err)
	}
	_ = writeEnvelopeFrame(s2, wrongEpochEnv)
	if n, err := s2.Read(buf); err == nil && n > 0 {
		t.Fatalf("expected Node A to reject wrong key_epoch envelope, read %d bytes", n)
	}
	_ = s2.Close()

	// Case 3: Valid member sends an event with forged Ed25519 signature over /peerpolis/sync/1.0.0.
	inviteToken, _, err := nodeA.groups.CreateInvite(ctx, groupA.GroupID, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := nodeB.groups.JoinGroupWithInvite(ctx, []byte(inviteToken)); err != nil {
		t.Fatalf("JoinGroupWithInvite: %v", err)
	}
	baselineA := snapshotGroupEventsSQL(t, nodeA.db, groupA.GroupID)

	s3, err := nodeB.host.Raw().NewStream(ctx, nodeA.host.PeerID(), SyncProtocolID)
	if err != nil {
		t.Fatalf("NewStream 3: %v", err)
	}
	helloB, err := nodeB.groups.buildSyncHello(ctx, groupA.GroupID)
	if err != nil {
		t.Fatalf("buildSyncHello: %v", err)
	}
	if err := writeSealedSyncMessage(s3, groupA, helloB); err != nil {
		t.Fatalf("write hello: %v", err)
	}

	// Drain responder hello + done.
	r3 := bufio.NewReader(s3)
	if _, err := readSealedSyncMessage(r3, groupA); err != nil {
		t.Fatalf("read responder hello: %v", err)
	}
	for {
		m, err := readSealedSyncMessage(r3, groupA)
		if err != nil {
			t.Fatalf("drain responder events: %v", err)
		}
		if m.Kind == syncKindDone {
			break
		}
	}

	// Send forged event (corrupted signature) + done.
	forgedEv := &pbv1.GroupEvent{
		GroupId:   groupA.GroupID,
		KeyEpoch:  groupA.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "FORGED_EVENT",
		Payload:   []byte("evil"),
	}
	if err := nodeB.identity.SignGroupEvent(forgedEv); err != nil {
		t.Fatalf("SignGroupEvent: %v", err)
	}
	forgedEv.Signature[0] ^= 0x55
	forgedRaw, err := ppcrypto.MarshalDeterministic(forgedEv)
	if err != nil {
		t.Fatalf("MarshalDeterministic forged: %v", err)
	}
	_ = writeSealedSyncMessage(s3, groupA, syncMessage{Kind: syncKindEvent, EventBytes: forgedRaw})
	_ = writeSealedSyncMessage(s3, groupA, syncMessage{Kind: syncKindDone})
	_ = s3.Close()

	// Give responder brief time to process stream and confirm SQLite state was NOT mutated.
	time.Sleep(150 * time.Millisecond)
	afterA := snapshotGroupEventsSQL(t, nodeA.db, groupA.GroupID)
	if len(afterA) != len(baselineA) {
		t.Fatalf("forged event polluted Node A SQLite: before=%d after=%d", len(baselineA), len(afterA))
	}
	for _, row := range afterA {
		if bytes.Equal(row.RawProtobuf, forgedRaw) {
			t.Fatal("forged event found in Node A SQLite")
		}
	}
}
