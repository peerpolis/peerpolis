package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/identity"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startHermeticM7Node(t *testing.T, dataDir, deviceName string) (*Node, pbv1.DaemonServiceClient) {
	t.Helper()
	ctx := context.Background()
	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	n, err := New(ctx, Config{
		DataDir:                dataDir,
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             deviceName,
		Passphrase:             "m7-hermetic-test-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 discardLogger,
	})
	if err != nil {
		t.Fatalf("node.New(%s): %v", deviceName, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(%s): %v", deviceName, err)
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("grpc.NewClient(%s): %v", deviceName, err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
	})
	return n, pbv1.NewDaemonServiceClient(conn)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	// Race-enabled full-suite runs share the host with every other package, so a
	// five-second budget is not a property of correctness. Give every wait a
	// generous floor, while still respecting an imminent test-binary deadline.
	budget := timeout
	if budget < 20*time.Second {
		budget = 20 * time.Second
	}
	if dl, ok := t.Deadline(); ok {
		if remaining := time.Until(dl) - 5*time.Second; remaining > 0 && remaining < budget {
			budget = remaining
		}
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", budget, desc)
}

func pairNodesViaGRPC(
	t *testing.T,
	ctx context.Context,
	clientHost pbv1.DaemonServiceClient,
	clientJoiner pbv1.DaemonServiceClient,
	joinerLabel string,
) (sessionID string, sasNumeric string, sasWords string, issuedCert *pbv1.DeviceCertificate) {
	t.Helper()

	createResp, err := clientHost.CreatePairingSession(ctx, &pbv1.CreatePairingSessionRequest{
		TtlSeconds: 120,
		DeviceName: "host-root",
	})
	if err != nil {
		t.Fatalf("CreatePairingSession: %v", err)
	}
	sessHost := createResp.GetSession()
	if sessHost.GetSessionId() == "" || sessHost.GetPairingUri() == "" || sessHost.GetQrAscii() == "" {
		t.Fatalf("expected non-empty session_id, pairing_uri, and qr_ascii, got %+v", sessHost)
	}

	joinResp, err := clientJoiner.JoinPairingSession(ctx, &pbv1.JoinPairingSessionRequest{
		PairingUri: sessHost.GetPairingUri(),
		DeviceName: joinerLabel,
	})
	if err != nil {
		t.Fatalf("JoinPairingSession: %v", err)
	}
	sessJoiner := joinResp.GetSession()
	if sessJoiner.GetState() != pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM {
		t.Fatalf("joiner state = %s, want AWAITING_SAS_CONFIRM", sessJoiner.GetState())
	}

	// Wait for Host to reach AWAITING_SAS_CONFIRM and assert identical SAS on both sides.
	var hostAwaiting *pbv1.PairingSessionInfo
	waitUntil(t, 5*time.Second, "host AWAITING_SAS_CONFIRM", func() bool {
		resp, gerr := clientHost.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sessHost.GetSessionId()})
		if gerr != nil {
			return false
		}
		hostAwaiting = resp.GetSession()
		return hostAwaiting.GetState() == pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM
	})

	if hostAwaiting.GetSasNumeric() == "" || hostAwaiting.GetSasWords() == "" {
		t.Fatalf("expected non-empty SAS on host: %+v", hostAwaiting)
	}
	if hostAwaiting.GetSasNumeric() != sessJoiner.GetSasNumeric() {
		t.Fatalf("numeric SAS mismatch: host=%q joiner=%q", hostAwaiting.GetSasNumeric(), sessJoiner.GetSasNumeric())
	}
	if hostAwaiting.GetSasWords() != sessJoiner.GetSasWords() {
		t.Fatalf("word SAS mismatch: host=%q joiner=%q", hostAwaiting.GetSasWords(), sessJoiner.GetSasWords())
	}

	confirmResp, err := clientHost.ConfirmPairingSAS(ctx, &pbv1.ConfirmPairingSASRequest{
		SessionId:   sessHost.GetSessionId(),
		Accept:      true,
		ExpectedSas: hostAwaiting.GetSasNumeric(),
	})
	if err != nil {
		t.Fatalf("ConfirmPairingSAS: %v", err)
	}
	if confirmResp.GetSession().GetState() != pbv1.PairingSessionState_PAIRING_STATE_COMPLETED {
		t.Fatalf("host confirmed state = %s, want COMPLETED", confirmResp.GetSession().GetState())
	}

	var joinerDone *pbv1.PairingSessionInfo
	waitUntil(t, 5*time.Second, "joiner COMPLETED", func() bool {
		resp, gerr := clientJoiner.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sessHost.GetSessionId()})
		if gerr != nil {
			return false
		}
		joinerDone = resp.GetSession()
		return joinerDone.GetState() == pbv1.PairingSessionState_PAIRING_STATE_COMPLETED
	})

	return sessHost.GetSessionId(), hostAwaiting.GetSasNumeric(), hostAwaiting.GetSasWords(), joinerDone.GetIssuedCertificate()
}

// TestMilestone7_DevicePairingQRSAS proves Integration Test A:
// Device A -> Device B QR/SAS pairing over /peerpolis/pairing/1.0.0, SAS match verification,
// valid DeviceCertificate delivery bound to Device A's UserID, persistence across restart,
// and a second session where SAS mismatch/rejection aborts without leaking credentials.
func TestMilestone7_DevicePairingQRSAS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dirA := t.TempDir()
	dirB := t.TempDir()
	dirC := t.TempDir()

	nodeA, clientA := startHermeticM7Node(t, dirA, "device-a-laptop")
	nodeB, clientB := startHermeticM7Node(t, dirB, "device-b-phone")

	origUserA := nodeA.UserID()
	origUserB := nodeB.UserID()
	if origUserA == origUserB {
		t.Fatal("expected distinct initial UserIDs before pairing")
	}

	// 1. Honest QR/SAS pairing Device A -> Device B.
	_, _, _, certB := pairNodesViaGRPC(t, ctx, clientA, clientB, "my-phone")
	if err := ppcrypto.VerifyDeviceCertificate(certB, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyDeviceCertificate(B): %v", err)
	}
	if nodeB.UserID() != origUserA {
		t.Fatalf("Device B UserID after pairing = %q, want Device A UserID %q", nodeB.UserID(), origUserA)
	}
	if nodeB.identity.HasRootKey() {
		t.Fatal("paired Device B must NOT hold Device A's raw root private key")
	}

	idBResp, err := clientB.GetIdentity(ctx, &pbv1.GetIdentityRequest{})
	if err != nil {
		t.Fatalf("GetIdentity(B): %v", err)
	}
	if idBResp.GetUserId() != origUserA || idBResp.GetDeviceCertificate().GetDeviceName() != "my-phone" {
		t.Fatalf("unexpected Device B identity after pairing: %+v", idBResp)
	}

	// Device A's ListDevices must list both Device A and paired Device B as ACTIVE.
	devList, err := clientA.ListDevices(ctx, &pbv1.ListDevicesRequest{IncludeRevoked: true})
	if err != nil {
		t.Fatalf("ListDevices(A): %v", err)
	}
	foundB := false
	for _, d := range devList.GetDevices() {
		if d.GetDeviceId() == nodeB.DeviceID() && d.GetStatus() == pbv1.DeviceStatus_DEVICE_STATUS_ACTIVE {
			foundB = true
		}
	}
	if !foundB {
		t.Fatalf("expected Device B (%s) as ACTIVE in ListDevices, got %+v", nodeB.DeviceID(), devList.GetDevices())
	}

	// Verify paired Device B persists its delegated identity cleanly across restart.
	if err := nodeB.Stop(ctx); err != nil {
		t.Fatalf("nodeB.Stop before restart: %v", err)
	}
	nodeB2, clientB2 := startHermeticM7Node(t, dirB, "device-b-phone")
	if nodeB2.UserID() != origUserA {
		t.Fatalf("restarted Device B UserID = %q, want %q", nodeB2.UserID(), origUserA)
	}
	if nodeB2.identity.HasRootKey() {
		t.Fatal("restarted paired Device B must remain delegated (no root key)")
	}
	if _, err := clientB2.ExportMnemonic(ctx, &pbv1.ExportMnemonicRequest{}); err == nil {
		t.Fatal("expected ExportMnemonic to fail on delegated paired device without root key")
	}

	// 2. Second session: SAS mismatch / rejection must abort immediately without leaking credentials.
	nodeC, clientC := startHermeticM7Node(t, dirC, "device-c-untrusted")
	origUserC := nodeC.UserID()

	create2, err := clientA.CreatePairingSession(ctx, &pbv1.CreatePairingSessionRequest{TtlSeconds: 60})
	if err != nil {
		t.Fatalf("CreatePairingSession(2): %v", err)
	}
	sess2ID := create2.GetSession().GetSessionId()
	if _, err := clientC.JoinPairingSession(ctx, &pbv1.JoinPairingSessionRequest{
		PairingUri: create2.GetSession().GetPairingUri(),
		DeviceName: "untrusted-tablet",
	}); err != nil {
		t.Fatalf("JoinPairingSession(C): %v", err)
	}
	waitUntil(t, 5*time.Second, "host session 2 AWAITING_SAS_CONFIRM", func() bool {
		r, gerr := clientA.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sess2ID})
		return gerr == nil && r.GetSession().GetState() == pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM
	})

	// Deliberately pass a mismatched SAS code -> must be rejected and abort session!
	if _, err := clientA.ConfirmPairingSAS(ctx, &pbv1.ConfirmPairingSASRequest{
		SessionId:   sess2ID,
		Accept:      true,
		ExpectedSas: "999-999-wrong",
	}); err == nil {
		t.Fatal("expected ConfirmPairingSAS with mismatched expected_sas to fail")
	}

	waitUntil(t, 5*time.Second, "joiner C REJECTED", func() bool {
		r, gerr := clientC.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sess2ID})
		return gerr == nil && r.GetSession().GetState() == pbv1.PairingSessionState_PAIRING_STATE_REJECTED
	})

	// Device C must NOT have received credentials or changed UserID.
	if nodeC.UserID() != origUserC || nodeC.UserID() == origUserA {
		t.Fatalf("Device C UserID leaked after rejected pairing: got %q, orig %q", nodeC.UserID(), origUserC)
	}
	devListAfter, err := clientA.ListDevices(ctx, &pbv1.ListDevicesRequest{IncludeRevoked: true})
	if err != nil {
		t.Fatalf("ListDevices(A) after reject: %v", err)
	}
	for _, d := range devListAfter.GetDevices() {
		if d.GetDeviceId() == nodeC.DeviceID() {
			t.Fatalf("rejected Device C unexpectedly appeared in Host devices list")
		}
	}
}

// TestMilestone7_DeviceRevocationAndKeyRotation proves Integration Test B:
// After pairing Device A and Device B inside a shared private group (with Peer C),
// Device A revokes Device B; DeviceRevocationEvent propagates to Peer C and Tier 0,
// the private group automatically rotates from epoch 1 to epoch 2 on A and C,
// and subsequent signed group events authored by revoked Device B are strictly rejected.
func TestMilestone7_DeviceRevocationAndKeyRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodeA, clientA := startHermeticM7Node(t, t.TempDir(), "device-a-root")
	nodeB, clientB := startHermeticM7Node(t, t.TempDir(), "device-b-paired")
	nodeC, clientC := startHermeticM7Node(t, t.TempDir(), "peer-c-member")

	// 1. Pair Device A -> Device B.
	pairNodesViaGRPC(t, ctx, clientA, clientB, "laptop-b")
	deviceBID := nodeB.DeviceID()

	// 2. Create a shared private group on Device A; join with both Device B and Peer C.
	grpResp, err := clientA.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "Studio Private",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := grpResp.GetGroup().GetGroupId()

	invResp, err := clientA.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 300})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	if _, err := clientB.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invResp.GetInviteToken()}); err != nil {
		t.Fatalf("JoinGroup(B): %v", err)
	}
	if _, err := clientC.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invResp.GetInviteToken()}); err != nil {
		t.Fatalf("JoinGroup(C): %v", err)
	}

	// Confirm Device B can publish a valid device-signed GroupEvent prior to revocation and it syncs to A & C.
	preRevEv, err := clientB.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
		GroupId:   groupID,
		EventType: "STUDIO_NOTE",
		Payload:   []byte("pre-revocation-event"),
	})
	if err != nil {
		t.Fatalf("PublishGroupEvent(B before revoke): %v", err)
	}
	if preRevEv.GetEvent().GetAuthorDeviceId() != deviceBID {
		t.Fatalf("expected AuthorDeviceId=%q, got %q", deviceBID, preRevEv.GetEvent().GetAuthorDeviceId())
	}

	// Ensure Device A & Peer C have synced Device B's pre-revocation event. Retry the
	// sync inside the wait loop and stop ignoring its error, so a transient failure is
	// retried instead of turning into a blind timeout.
	preRevEventID := preRevEv.GetEvent().GetEventId()
	waitUntil(t, 20*time.Second, "Device A has Device B pre-revocation event", func() bool {
		if err := nodeA.groupMgr.SyncGroupWithPeer(ctx, groupID, nodeB.host.PeerID()); err != nil {
			return false
		}
		has, _ := nodeA.repo.HasGroupEvent(ctx, groupID, preRevEventID)
		return has
	})
	waitUntil(t, 20*time.Second, "Peer C has Device B pre-revocation event", func() bool {
		if err := nodeC.groupMgr.SyncGroupWithPeer(ctx, groupID, nodeA.host.PeerID()); err != nil {
			return false
		}
		has, _ := nodeC.repo.HasGroupEvent(ctx, groupID, preRevEventID)
		return has
	})

	// 3. Device A revokes Device B.
	revResp, err := clientA.RevokeDevice(ctx, &pbv1.RevokeDeviceRequest{
		DeviceId: deviceBID,
		Reason:   "compromised laptop",
	})
	if err != nil {
		t.Fatalf("RevokeDevice(B): %v", err)
	}
	if revResp.GetGroupsNotified() < 2 { // Tier 0 Self-Group + Studio Private
		t.Fatalf("expected >= 2 groups notified, got %d", revResp.GetGroupsNotified())
	}
	if revResp.GetGroupsRotated() < 1 {
		t.Fatalf("expected >= 1 group automatically rotated, got %d", revResp.GetGroupsRotated())
	}

	// Verify Device B is marked REVOKED in ListDevices.
	devList, err := clientA.ListDevices(ctx, &pbv1.ListDevicesRequest{IncludeRevoked: true})
	if err != nil {
		t.Fatalf("ListDevices: %v", err)
	}
	foundRevoked := false
	for _, d := range devList.GetDevices() {
		if d.GetDeviceId() == deviceBID && d.GetStatus() == pbv1.DeviceStatus_DEVICE_STATUS_REVOKED {
			foundRevoked = true
		}
	}
	if !foundRevoked {
		t.Fatalf("expected Device B (%s) to be REVOKED in ListDevices, got %+v", deviceBID, devList.GetDevices())
	}

	// Verify group key_epoch automatically rotated to epoch 2 on BOTH Device A and Peer C,
	// and DeviceRevocationEvent tombstone propagated to Peer C!
	grpA, err := clientA.GetGroup(ctx, &pbv1.GetGroupRequest{GroupId: groupID})
	if err != nil || grpA.GetGroup().GetKeyEpoch() != 2 {
		t.Fatalf("Device A group epoch = %d (err=%v), want 2", grpA.GetGroup().GetKeyEpoch(), err)
	}
	waitUntil(t, 5*time.Second, "Peer C receives revocation tombstone & rotates to epoch 2", func() bool {
		revokedOnC, rerr := nodeC.repo.IsDeviceRevoked(ctx, deviceBID)
		gC, gerr := nodeC.repo.GetGroup(ctx, groupID)
		return rerr == nil && revokedOnC && gerr == nil && gC.KeyEpoch == 2
	})

	// 4. Verify subsequent signed group events authored by revoked Device B are REJECTED:
	// (a) Device B is stuck on epoch 1 -> sync handshake to Device A & Peer C must fail.
	if err := nodeB.groupMgr.SyncGroupWithPeer(ctx, groupID, nodeA.host.PeerID()); err == nil {
		t.Fatal("expected /peerpolis/sync/1.0.0 from revoked Device B to Device A to be rejected")
	}
	if err := nodeB.groupMgr.SyncGroupWithPeer(ctx, groupID, nodeC.host.PeerID()); err == nil {
		t.Fatal("expected /peerpolis/sync/1.0.0 from revoked Device B to Peer C to be rejected")
	}

	// (b) Even if a signed event from revoked Device B is sealed under the NEW epoch 2 GroupSecret
	// (testing cryptographic revocation enforcement independent of key rotation), Device A and Peer C MUST reject it!
	rotatedGroupA, err := nodeA.repo.GetGroup(ctx, groupID)
	if err != nil {
		t.Fatalf("load rotated group A: %v", err)
	}
	forgedAtEpoch2 := &pbv1.GroupEvent{
		GroupId:   groupID,
		KeyEpoch:  rotatedGroupA.KeyEpoch,
		Timestamp: time.Now().UTC().Unix(),
		EventType: "STUDIO_NOTE",
		Payload:   []byte("post-revocation-unauthorized-write"),
	}
	if err := nodeB.identity.SignGroupEvent(forgedAtEpoch2); err != nil {
		t.Fatalf("Device B SignGroupEvent: %v", err)
	}
	evBytes, err := ppcrypto.MarshalDeterministic(forgedAtEpoch2)
	if err != nil {
		t.Fatalf("MarshalDeterministic: %v", err)
	}
	envAtEpoch2, err := ppcrypto.SealGroupEnvelope(groupID, rotatedGroupA.KeyEpoch, rotatedGroupA.GroupSecret, evBytes)
	if err != nil {
		t.Fatalf("SealGroupEnvelope: %v", err)
	}

	if _, err := nodeA.groupMgr.IngestEnvelope(ctx, groupID, envAtEpoch2, nodeB.host.PeerID()); !errors.Is(err, identity.ErrDeviceRevoked) {
		t.Fatalf("expected ErrDeviceRevoked on Device A for revoked Device B event, got %v", err)
	}
	if _, err := nodeC.groupMgr.IngestEnvelope(ctx, groupID, envAtEpoch2, nodeB.host.PeerID()); !errors.Is(err, identity.ErrDeviceRevoked) {
		t.Fatalf("expected ErrDeviceRevoked on Peer C for revoked Device B event, got %v", err)
	}
	if has, _ := nodeA.repo.HasGroupEvent(ctx, groupID, forgedAtEpoch2.EventId); has {
		t.Fatal("revoked Device B event was unexpectedly persisted on Device A")
	}
}

// TestMilestone7_SocialRecovery2Of3 proves Integration Test C:
// User splits root secret across 3 Tier 1 (Dyadic) custodian peers, wipes local identity,
// fails with M-1 (1) custodian, then collects shares from any 2 peers and recovers the exact
// original UserID and Ed25519 root keypair (verified across restart).
func TestMilestone7_SocialRecovery2Of3(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dirU := t.TempDir()
	nodeU, clientU := startHermeticM7Node(t, dirU, "owner-desktop")
	nodeP1, clientP1 := startHermeticM7Node(t, t.TempDir(), "custodian-1")
	nodeP2, clientP2 := startHermeticM7Node(t, t.TempDir(), "custodian-2")
	nodeP3, clientP3 := startHermeticM7Node(t, t.TempDir(), "custodian-3")

	origUserID := nodeU.UserID()
	origUserPub := nodeU.identity.UserPublicKey()

	// Establish 3 Tier 1 (GROUP_TIER_DYADIC) trust circles between U and P1, P2, P3.
	custodians := []struct {
		name   string
		node   *Node
		client pbv1.DaemonServiceClient
	}{
		{"dyadic-p1", nodeP1, clientP1},
		{"dyadic-p2", nodeP2, clientP2},
		{"dyadic-p3", nodeP3, clientP3},
	}
	var custodianUIDs []string
	var custodianAddrs []string
	for _, c := range custodians {
		gResp, err := clientU.CreateGroup(ctx, &pbv1.CreateGroupRequest{
			Name: c.name,
			Tier: pbv1.GroupTier_GROUP_TIER_DYADIC,
		})
		if err != nil {
			t.Fatalf("CreateGroup(%s): %v", c.name, err)
		}
		inv, err := clientU.CreateInvite(ctx, &pbv1.CreateInviteRequest{
			GroupId:    gResp.GetGroup().GetGroupId(),
			TtlSeconds: 300,
		})
		if err != nil {
			t.Fatalf("CreateInvite(%s): %v", c.name, err)
		}
		if _, err := c.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: inv.GetInviteToken()}); err != nil {
			t.Fatalf("JoinGroup(%s): %v", c.name, err)
		}
		// Ensure U knows custodian's peer record and membership deterministically.
		waitUntil(t, 5*time.Second, "owner sees dyadic custodian "+c.name, func() bool {
			ok, _ := nodeU.repo.IsDyadicPeer(ctx, origUserID, c.node.UserID())
			return ok
		})
		custodianUIDs = append(custodianUIDs, c.node.UserID())
		custodianAddrs = append(custodianAddrs, c.node.P2PAddrs()[0])
	}

	// Split 2-of-3 across P1, P2, P3 and deliver over /peerpolis/recovery/1.0.0.
	splitResp, err := clientU.CreateSocialRecoveryShares(ctx, &pbv1.CreateSocialRecoverySharesRequest{
		Threshold:          2,
		CustodianUserIds:   custodianUIDs,
		CustodianAddrs:     custodianAddrs,
		RecoveryPassphrase: "family-vault-passphrase",
	})
	if err != nil {
		t.Fatalf("CreateSocialRecoveryShares: %v", err)
	}
	if splitResp.GetThreshold() != 2 || splitResp.GetTotalShares() != 3 || len(splitResp.GetDeliveredCustodians()) != 3 {
		t.Fatalf("unexpected split response: threshold=%d total=%d delivered=%d",
			splitResp.GetThreshold(), splitResp.GetTotalShares(), len(splitResp.GetDeliveredCustodians()))
	}

	// Wipe original node completely and spin up a brand-new wiped node in a fresh directory.
	if err := nodeU.Stop(ctx); err != nil {
		t.Fatalf("nodeU.Stop: %v", err)
	}
	wipedDir := t.TempDir()
	nodeRecovered, clientRecovered := startHermeticM7Node(t, wipedDir, "recovered-laptop")
	if nodeRecovered.UserID() == origUserID {
		t.Fatal("fresh wiped node unexpectedly matched original UserID before recovery")
	}

	// Attempting recovery with only 1 custodian (M-1) must fail.
	if _, err := clientRecovered.RecoverFromSocialShares(ctx, &pbv1.RecoverFromSocialSharesRequest{
		OwnerUserId:        origUserID,
		RecoveryId:         splitResp.GetRecoveryId(),
		CustodianAddrs:     []string{custodianAddrs[0]},
		RecoveryPassphrase: "family-vault-passphrase",
	}); err == nil {
		t.Fatal("expected social recovery with only 1 share (M-1) to fail")
	}

	// Wrong recovery passphrase must also fail.
	if _, err := clientRecovered.RecoverFromSocialShares(ctx, &pbv1.RecoverFromSocialSharesRequest{
		OwnerUserId:        origUserID,
		RecoveryId:         splitResp.GetRecoveryId(),
		CustodianAddrs:     []string{custodianAddrs[0], custodianAddrs[2]},
		RecoveryPassphrase: "wrong-passphrase",
	}); err == nil {
		t.Fatal("expected social recovery with wrong passphrase to fail")
	}

	// Collect shares from 2 of the 3 custodians (P1 and P3) and recover exact original UserID & Ed25519 key!
	recResp, err := clientRecovered.RecoverFromSocialShares(ctx, &pbv1.RecoverFromSocialSharesRequest{
		OwnerUserId:        origUserID,
		RecoveryId:         splitResp.GetRecoveryId(),
		CustodianAddrs:     []string{custodianAddrs[0], custodianAddrs[2]},
		RecoveryPassphrase: "family-vault-passphrase",
		DeviceName:         "restored-workstation",
	})
	if err != nil {
		t.Fatalf("RecoverFromSocialShares(P1, P3): %v", err)
	}
	if recResp.GetUserId() != origUserID || recResp.GetSharesUsed() != 2 {
		t.Fatalf("unexpected RecoverFromSocialShares result: user_id=%q want=%q shares_used=%d",
			recResp.GetUserId(), origUserID, recResp.GetSharesUsed())
	}
	if !bytes.Equal(nodeRecovered.identity.UserPublicKey(), origUserPub) {
		t.Fatal("recovered Ed25519 root public key does not match original")
	}

	// Verify recovered Ed25519 root private key produces valid signatures under origUserPub.
	probeMsg := []byte("milestone-7-social-recovery-proof")
	sig, err := nodeRecovered.identity.SignAsUser(probeMsg)
	if err != nil || !ed25519.Verify(origUserPub, probeMsg, sig) {
		t.Fatalf("recovered root key signature failed verification: err=%v", err)
	}

	// Restart recovered node from disk and confirm exact identity persistence.
	if err := nodeRecovered.Stop(ctx); err != nil {
		t.Fatalf("nodeRecovered.Stop: %v", err)
	}
	nodeReloaded, _ := startHermeticM7Node(t, wipedDir, "restored-workstation")
	if nodeReloaded.UserID() != origUserID || !bytes.Equal(nodeReloaded.identity.UserPublicKey(), origUserPub) {
		t.Fatalf("reloaded recovered node identity mismatch: got %q want %q", nodeReloaded.UserID(), origUserID)
	}
}

// TestMilestone7_MnemonicExportRecoverAndCleanShutdown verifies BIP-39 24-word export & recovery
// across nodes via gRPC and confirms zero leaked PeerPolis goroutines after Stop.
func TestMilestone7_MnemonicExportRecoverAndCleanShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dir1 := t.TempDir()
	dir2 := t.TempDir()

	node1, client1 := startHermeticM7Node(t, dir1, "origin-node")
	origUID := node1.UserID()
	origPub := node1.identity.UserPublicKey()

	expResp, err := client1.ExportMnemonic(ctx, &pbv1.ExportMnemonicRequest{})
	if err != nil {
		t.Fatalf("ExportMnemonic: %v", err)
	}
	if expResp.GetUserId() != origUID || len(strings.Fields(expResp.GetMnemonic())) != 24 {
		t.Fatalf("unexpected ExportMnemonic response: uid=%q words=%d", expResp.GetUserId(), len(strings.Fields(expResp.GetMnemonic())))
	}

	node2, client2 := startHermeticM7Node(t, dir2, "fresh-node")
	if node2.UserID() == origUID {
		t.Fatal("expected distinct initial UserID on fresh node2")
	}

	recResp, err := client2.RecoverFromMnemonic(ctx, &pbv1.RecoverFromMnemonicRequest{
		Mnemonic:   expResp.GetMnemonic(),
		DeviceName: "restored-from-mnemonic",
	})
	if err != nil {
		t.Fatalf("RecoverFromMnemonic: %v", err)
	}
	if recResp.GetUserId() != origUID || !bytes.Equal(node2.identity.UserPublicKey(), origPub) {
		t.Fatalf("recovered UserID = %q, want %q", recResp.GetUserId(), origUID)
	}

	if err := node1.Stop(ctx); err != nil {
		t.Fatalf("node1.Stop: %v", err)
	}
	if err := node2.Stop(ctx); err != nil {
		t.Fatalf("node2.Stop: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		leaked := findLeakedNodeGoroutines()
		if len(leaked) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak detected after M7 Node.Stop:\n%s", strings.Join(leaked, "\n\n"))
		}
		runtime.GC()
		time.Sleep(50 * time.Millisecond)
	}
}
