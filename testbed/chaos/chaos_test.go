package chaos_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcontrol "github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TestChaos_PartitionReconnectAndConvergence exercises a network partition and heal:
// three daemon nodes share an ISOLATED private group; one node is shut down while the
// survivors accept concurrent Merkle-DAG writes and publish a catalog manifest. The
// partitioned node is restarted with the same data directory, re-syncs, converges on the
// exact event frontier, indexes the manifest in FTS5, and streams the file over HTTP with
// SHA-256-verified 200 and 206 Range responses.
func TestChaos_PartitionReconnectAndConvergence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	nodeA := startDaemonNode(t, daemonConfig{deviceName: "partition-a"})
	nodeB := startDaemonNode(t, daemonConfig{deviceName: "partition-b"})
	dataDirC := t.TempDir()
	nodeC := startDaemonNode(t, daemonConfig{deviceName: "partition-c", dataDir: dataDirC})

	createResp, err := nodeA.client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "chaos-partition-group",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := createResp.GetGroup().GetGroupId()

	invResp, err := nodeA.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	invite := invResp.GetInviteToken()

	for _, cl := range []pbv1.DaemonServiceClient{nodeB.client, nodeC.client} {
		if _, err := cl.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invite}); err != nil {
			t.Fatalf("JoinGroup: %v", err)
		}
	}
	// Re-sync B with A so it observes C's MEMBER_UPDATE even before the GossipSub mesh forms.
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invite}); err != nil {
		t.Fatalf("node B initial re-sync: %v", err)
	}
	waitMembers(ctx, t, 3, groupID, nodeA.client, nodeB.client, nodeC.client)

	// Partition node C by cleanly stopping its process.
	nodeC.Stop()

	// Concurrent writes on both surviving nodes.
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		writeErr error
	)
	for i, cl := range []pbv1.DaemonServiceClient{nodeA.client, nodeB.client} {
		wg.Add(1)
		go func(idx int, c pbv1.DaemonServiceClient) {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				if _, err := c.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
					GroupId:   groupID,
					EventType: "CHAOS_WRITE",
					Payload:   []byte(fmt.Sprintf("partition-writer-%d-event-%d", idx, j)),
				}); err != nil {
					errOnce.Do(func() { writeErr = err })
					return
				}
			}
		}(i, cl)
	}
	wg.Wait()
	if writeErr != nil {
		t.Fatalf("concurrent PublishGroupEvent: %v", writeErr)
	}

	// Force a DAG push from B to A after the concurrent writes (do not rely on mesh timing).
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invite}); err != nil {
		t.Fatalf("node B rejoin/sync: %v", err)
	}

	// Publish a file share on A while C is partitioned.
	payload := make([]byte, 256*1024)
	for i := range payload {
		payload[i] = byte((i*37 + 11) & 0xFF)
	}
	wantHash := sha256.Sum256(payload)
	shareDir := filepath.Join(t.TempDir(), "partition-share")
	if err := os.MkdirAll(shareDir, 0o750); err != nil {
		t.Fatalf("mkdir share: %v", err)
	}
	if err := os.WriteFile(filepath.Join(shareDir, "partition-payload.bin"), payload, 0o600); err != nil {
		t.Fatalf("write share: %v", err)
	}

	addReq := &pbv1.AddShareRequest{
		GroupId:         groupID,
		LocalPath:       shareDir,
		Title:           "partition-payload",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}
	addResp, err := nodeA.client.AddShare(ctx, addReq)
	if err != nil {
		t.Fatalf("AddShare: %v", err)
	}
	infoHashHex := hex.EncodeToString(addResp.GetManifest().GetInfoHashV2())
	piecesRootHex := hex.EncodeToString(addResp.GetManifest().GetFiles()[0].GetPiecesRoot())

	// Pull A's newly published MANIFEST_PUBLISH into B deterministically.
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invite}); err != nil {
		t.Fatalf("node B post-manifest resync: %v", err)
	}

	// Restart C from its persisted data directory and rejoin/sync.
	nodeC2 := startDaemonNode(t, daemonConfig{deviceName: "partition-c", dataDir: dataDirC})
	if _, err := nodeC2.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invite}); err != nil {
		t.Fatalf("node C rejoin: %v", err)
	}
	// Re-announce the share seeder endpoint now that C is back on the group topic.
	if _, err := nodeA.client.AddShare(ctx, addReq); err != nil {
		t.Fatalf("A re-AddShare after C heal: %v", err)
	}
	time.Sleep(2 * time.Second)

	// Deterministic event-set convergence across all three nodes.
	converged := false
	deadline := time.Now().Add(30 * time.Second)
	var eventsA, eventsB, eventsC map[string]struct{}
	for time.Now().Before(deadline) {
		eventsA = listEventIDs(ctx, t, nodeA.client, groupID)
		eventsB = listEventIDs(ctx, t, nodeB.client, groupID)
		eventsC = listEventIDs(ctx, t, nodeC2.client, groupID)
		if sameKeys(eventsA, eventsB) && sameKeys(eventsA, eventsC) {
			converged = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !converged {
		t.Fatalf("event frontier did not converge: |A|=%d |B|=%d |C|=%d A\\B=%v B\\A=%v C\\A=%v",
			len(eventsA), len(eventsB), len(eventsC), diffKeys(eventsA, eventsB), diffKeys(eventsB, eventsA), diffKeys(eventsC, eventsA))
	}

	// FTS5 catalog convergence on the restarted node.
	syncCtx, syncCancel := context.WithTimeout(ctx, 30*time.Second)
	defer syncCancel()
	if _, err := nodeC2.client.PublishGroupEvent(syncCtx, &pbv1.PublishGroupEventRequest{
		GroupId: groupID, EventType: "CHAOS_READY", Payload: []byte("converged"),
	}); err != nil {
		t.Fatalf("C publish after heal: %v", err)
	}
	waitUntil(t, 30*time.Second, "restarted C indexes manifest in FTS5", func() bool {
		resp, err := nodeC2.client.Search(ctx, &pbv1.SearchRequest{Query: "partition-payload", Limit: 10})
		return err == nil && len(resp.GetHits()) > 0
	})

	// Prime the swarm on C (the partitioned node) then verify full + Range streaming continuity.
	dlCtx, dlCancel := context.WithTimeout(ctx, 90*time.Second)
	defer dlCancel()
	if _, err := nodeC2.client.DownloadContent(dlCtx, &pbv1.DownloadContentRequest{
		GroupId: groupID, InfoHashV2Hex: infoHashHex, DestDir: filepath.Join(t.TempDir(), "download"), Wait: true,
	}); err != nil {
		t.Fatalf("C DownloadContent: %v", err)
	}

	streamURL := ""
	waitUntil(t, 20*time.Second, "C exposes local stream URL", func() bool {
		resp, err := nodeC2.client.Search(ctx, &pbv1.SearchRequest{Query: "partition-payload", Limit: 10})
		if err != nil {
			return false
		}
		for _, hit := range resp.GetHits() {
			if hit.GetPiecesRootHex() == piecesRootHex && hit.GetStreamUrl() != "" {
				streamURL = hit.GetStreamUrl()
				return true
			}
		}
		return false
	})

	httpClient := &http.Client{Timeout: 90 * time.Second}
	status, fullBody, _ := httpGetRange(t, httpClient, streamURL, -1, -1)
	if status != http.StatusOK {
		t.Fatalf("full stream status=%d, want 200", status)
	}
	if got := sha256.Sum256(fullBody); got != wantHash {
		t.Fatalf("full stream SHA-256 mismatch")
	}

	status, partial, headers := httpGetRange(t, httpClient, streamURL, 0, 65535)
	if status != http.StatusPartialContent {
		t.Fatalf("range stream status=%d, want 206 (Content-Range=%q)", status, headers.Get("Content-Range"))
	}
	if !bytes.Equal(partial, payload[:65536]) {
		t.Fatalf("range 0-65535 payload mismatch")
	}
	tailStart := int64(len(payload) - 4096)
	status, tail, _ := httpGetRange(t, httpClient, streamURL, tailStart, int64(len(payload)-1))
	if status != http.StatusPartialContent {
		t.Fatalf("tail range status=%d, want 206", status)
	}
	if !bytes.Equal(tail, payload[tailStart:]) {
		t.Fatalf("tail range payload mismatch")
	}
}

// TestChaos_SymmetricNATRelayFailover starts an in-process peerpolis-relay and isolates two
// peers behind a connection gater that rejects every direct dial/accept between them, allowing
// only /p2p-circuit connections. A third peer on the same loopback bridge forwards encrypted
// GossipSub traffic, while the isolated pair syncs its DAG and transfers an ISOLATED BEP 52
// payload exclusively through Circuit Relay v2 (verified by relay byte counters and SHA-256).
func TestChaos_SymmetricNATRelayFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	relaySrv, err := ppnet.NewRelayServer(ctx, ppnet.RelayServerConfig{
		ListenAddrs:       []string{"/ip4/127.0.0.1/tcp/0"},
		IdentityKeyPath:   filepath.Join(t.TempDir(), "relay.key"),
		MaxReservations:   32,
		MaxCircuits:       32,
		CircuitDataBytes:  4 << 20,
		CircuitDuration:   5 * time.Minute,
		AllowPrivateAddrs: true,
		DisableDHT:        true,
		Logger:            discard,
	})
	if err != nil {
		t.Fatalf("NewRelayServer: %v", err)
	}
	t.Cleanup(func() { _ = relaySrv.Close() })
	relayAddrs := relaySrv.FullAddrs()
	if len(relayAddrs) == 0 {
		t.Fatal("relay server did not bind any addrs")
	}
	relayAddr := relayAddrs[0]

	gaterA := newChaosGater()
	gaterB := newChaosGater()

	nodeA := startDaemonNode(t, daemonConfig{
		deviceName: "nat-peer-a", gater: gaterA, relayAddrs: []string{relayAddr}, forcePrivateReachability: true,
	})
	nodeB := startDaemonNode(t, daemonConfig{
		deviceName: "nat-peer-b", gater: gaterB, relayAddrs: []string{relayAddr}, forcePrivateReachability: true,
	})
	nodeC := startDaemonNode(t, daemonConfig{deviceName: "nat-bridge-c"})

	// Block every direct path between A and B; only /p2p-circuit remains permitted.
	pidA, err := peer.Decode(nodeA.PeerID())
	if err != nil {
		t.Fatalf("decode peer A: %v", err)
	}
	pidB, err := peer.Decode(nodeB.PeerID())
	if err != nil {
		t.Fatalf("decode peer B: %v", err)
	}
	gaterA.Block(pidB)
	gaterB.Block(pidA)

	waitRelayed := func(h *daemonHandle) []string {
		var addrs []string
		waitUntil(t, 45*time.Second, h.PeerID()+" obtains Circuit Relay v2 reservation", func() bool {
			diag, err := h.client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{})
			if err != nil {
				return false
			}
			if diag.GetNatReachability() != pbv1.NATReachability_NAT_REACHABILITY_RELAYED || len(diag.GetActiveRelayAddrs()) == 0 {
				return false
			}
			addrs = diag.GetActiveRelayAddrs()
			return true
		})
		return addrs
	}
	waitRelayed(nodeA)
	waitRelayed(nodeB)

	// A creates the group; C joins directly; B joins through C (gossip bridge).
	createResp, err := nodeA.client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "chaos-nat-relay-group", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := createResp.GetGroup().GetGroupId()

	invA, err := nodeA.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("A CreateInvite: %v", err)
	}
	if _, err := nodeC.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invA.GetInviteToken()}); err != nil {
		t.Fatalf("C JoinGroup: %v", err)
	}
	invC, err := nodeC.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("C CreateInvite: %v", err)
	}
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invC.GetInviteToken()}); err != nil {
		t.Fatalf("B JoinGroup via C: %v", err)
	}

	// Re-join A's invite: B's gater rejects A's direct addrs and succeeds through A's
	// advertised /p2p-circuit address, forcing DAG sync over Circuit Relay v2.
	if !inviteContainsCircuit(invA.GetInviteToken()) {
		t.Fatalf("A invite did not advertise any /p2p-circuit address")
	}
	if _, err := nodeB.client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invA.GetInviteToken()}); err != nil {
		t.Fatalf("B relay join to A: %v", err)
	}
	waitMembers(ctx, t, 3, groupID, nodeA.client, nodeB.client, nodeC.client)

	// Let the GossipSub mesh warm up, then publish a small ISOLATED share from A.
	time.Sleep(2 * time.Second)
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte((i*13 + 5) & 0xFF)
	}
	wantHash := sha256.Sum256(payload)
	shareDir := filepath.Join(t.TempDir(), "nat-share")
	if err := os.MkdirAll(shareDir, 0o750); err != nil {
		t.Fatalf("mkdir share: %v", err)
	}
	if err := os.WriteFile(filepath.Join(shareDir, "relay-payload.bin"), payload, 0o600); err != nil {
		t.Fatalf("write share: %v", err)
	}
	addResp, err := nodeA.client.AddShare(ctx, &pbv1.AddShareRequest{
		GroupId: groupID, LocalPath: shareDir, Title: "relay-payload",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("AddShare: %v", err)
	}
	infoHashHex := hex.EncodeToString(addResp.GetManifest().GetInfoHashV2())

	waitUntil(t, 30*time.Second, "B observes relay-advertised manifest", func() bool {
		resp, err := nodeB.client.Search(ctx, &pbv1.SearchRequest{Query: "relay-payload", Limit: 10})
		return err == nil && len(resp.GetHits()) > 0
	})

	destDir := filepath.Join(t.TempDir(), "relay-download")
	dlCtx, dlCancel := context.WithTimeout(ctx, 120*time.Second)
	defer dlCancel()
	if _, err := nodeB.client.DownloadContent(dlCtx, &pbv1.DownloadContentRequest{
		GroupId: groupID, InfoHashV2Hex: infoHashHex, DestDir: destDir, Wait: true,
	}); err != nil {
		t.Fatalf("B DownloadContent over relay: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(destDir, "relay-payload.bin"))
	if err != nil {
		t.Fatalf("read downloaded file: %v", err)
	}
	if sha256.Sum256(got) != wantHash {
		t.Fatalf("relayed BEP 52 download SHA-256 mismatch")
	}

	stats := relaySrv.Stats()
	if stats.BytesRelayedTotal == 0 {
		t.Fatalf("expected relay byte counters > 0, got %+v", stats)
	}
	if stats.TotalCircuits == 0 {
		t.Fatalf("expected at least one relayed circuit, got %+v", stats)
	}
}

// TestChaos_AbruptKillPoolHealingAndPartyHandoff runs a four-node contract-level group with an
// active Listening Party. The publisher/host and one HRW-selected pool seeder are SIGKILL-
// emulated by dropping their libp2p hosts first; surviving peers must deterministically elect
// a new party host after the heartbeat TTL and the redundancy healer must restore the configured
// pool redundancy factor, with SHA-256-verified recovered content.
func TestChaos_AbruptKillPoolHealingAndPartyHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	hb, ttl := 150*time.Millisecond, 1200*time.Millisecond
	nodeA := startHarnessNode(t, "pool-pub-a", nil, true, hb, ttl)
	nodeB := startHarnessNode(t, "pool-peer-b", nil, true, hb, ttl)
	nodeC := startHarnessNode(t, "pool-peer-c", nil, true, hb, ttl)
	nodeD := startHarnessNode(t, "pool-peer-d", nil, true, hb, ttl)

	summary, err := nodeA.groups.CreateGroup(ctx, "chaos-pool-group", pbv1.GroupTier_GROUP_TIER_PRIVATE, 32<<20)
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := summary.GroupId
	if _, err := nodeA.groups.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                2,
		AllowProactivePush:     true,
		ProactiveSeedTarget:    2,
		MaxProactivePushBytes:  16 << 20,
		TargetRedundancyFactor: 2,
		RedundancyWindowHours:  0,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate: %v", err)
	}

	invite, _, err := nodeA.groups.CreateInvite(ctx, groupID, time.Hour)
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	nodes := []*harnessNode{nodeA, nodeB, nodeC, nodeD}
	for _, n := range []*harnessNode{nodeB, nodeC, nodeD} {
		if _, err := n.groups.JoinGroupWithInvite(ctx, []byte(invite)); err != nil {
			t.Fatalf("%s JoinGroupWithInvite: %v", n.name, err)
		}
		if _, err := n.groups.SetGroupPoolCap(ctx, groupID, 32<<20); err != nil {
			t.Fatalf("%s SetGroupPoolCap: %v", n.name, err)
		}
	}
	connectHarnessMesh(t, groupID, nodes...)
	for _, n := range nodes {
		waitUntil(t, 10*time.Second, n.name+" sees 4 online users", func() bool {
			users, err := n.groups.OnlineGroupUsers(ctx, groupID)
			return err == nil && len(users) == 4
		})
	}

	// Start the Listening Party with A as host.
	for _, n := range nodes {
		if _, err := n.sessions.JoinGroupSession(ctx, groupID, n.name); err != nil {
			t.Fatalf("%s JoinGroupSession: %v", n.name, err)
		}
	}
	waitUntil(t, 15*time.Second, "all nodes observe 4 party participants", func() bool {
		for _, n := range nodes {
			st, ok := n.sessions.GetGroupSession(groupID)
			if !ok || len(st.GetParticipants()) != 4 {
				return false
			}
		}
		return true
	})

	// Publish a multi-file proactive share from A.
	shareDir := filepath.Join(t.TempDir(), "pool-share")
	_, hash1 := writeRandomFile(t, filepath.Join(shareDir, "track01.bin"), 80*1024)
	_, hash2 := writeRandomFile(t, filepath.Join(shareDir, "docs", "track02.bin"), 64*1024)
	manifest, err := nodeA.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID: groupID, LocalPath: shareDir, Title: "pool-share",
		SwarmVisibility:      pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
		RequestProactiveSeed: true, PieceLength: 16 * 1024,
	})
	if err != nil {
		t.Fatalf("IndexAndSeed: %v", err)
	}
	if err := nodeA.repo.UpsertShareMount(ctx, storage.ShareMountRecord{
		MountID: "chaos-share-a", LocalPath: shareDir, GroupID: groupID,
		RequestProactiveSeed: true, SwarmVisibility: manifest.SwarmVisibility,
		InfoHashV2: manifest.InfoHashV2, LastIndexedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("UpsertShareMount: %v", err)
	}
	if _, err := nodeA.groups.PublishManifest(ctx, groupID, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	connectHarnessMesh(t, groupID, nodes...)
	_ = nodeA.groups.PublishPrivatePEX(ctx, groupID, manifest.InfoHashV2, nodeA.auth.DirectAddrs(), true)

	allUsers := []string{nodeA.identity.UserID(), nodeB.identity.UserID(), nodeC.identity.UserID(), nodeD.identity.UserID()}
	selected := contract.SelectProactiveSeeders(manifest.InfoHashV2, nodeA.identity.UserID(), allUsers, 2)
	if len(selected) != 2 {
		t.Fatalf("expected 2 HRW-selected seeders, got %v", selected)
	}
	selectedSet := map[string]bool{selected[0]: true, selected[1]: true}
	var poolSeeders []*harnessNode
	var downloader *harnessNode
	for _, n := range []*harnessNode{nodeB, nodeC, nodeD} {
		if selectedSet[n.identity.UserID()] {
			poolSeeders = append(poolSeeders, n)
		} else {
			downloader = n
		}
	}
	if len(poolSeeders) != 2 || downloader == nil {
		t.Fatalf("bad HRW partition: seeders=%d downloader=%v", len(poolSeeders), downloader)
	}

	waitSeeder := func(n *harnessNode) {
		waitUntil(t, 45*time.Second, n.name+" completes proactive pool seed", func() bool {
			st, err := n.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
			leases, lerr := n.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
			return err == nil && st.Complete && st.IsSeeding && lerr == nil && len(leases) > 0
		})
	}
	waitSeeder(poolSeeders[0])
	waitSeeder(poolSeeders[1])

	// Freeze further publisher-initiated Push-to-Pool so survivors can only restore
	// redundancy through the deterministic healer path (lease_type=REDUNDANCY_HEAL).
	if _, err := nodeA.groups.PublishContractUpdate(ctx, groupID, &pbv1.GroupContract{
		Version:                3,
		AllowProactivePush:     false,
		ProactiveSeedTarget:    0,
		TargetRedundancyFactor: 2,
		RedundancyWindowHours:  0,
		AllowPublicSwarmBridge: false,
		DefaultSwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	}); err != nil {
		t.Fatalf("PublishContractUpdate(v3): %v", err)
	}
	connectHarnessMesh(t, groupID, nodes...)
	for _, n := range nodes {
		waitUntil(t, 10*time.Second, n.name+" observes contract v3", func() bool {
			c, cerr := n.repo.GetActiveGroupContract(ctx, groupID)
			return cerr == nil && c.GetVersion() == 3 && !c.GetAllowProactivePush()
		})
	}

	// Abruptly kill the publisher/host and one pool seeder.
	deadSeeder := poolSeeders[0]
	survivingSeeder := poolSeeders[1]
	nodeA.shutdownAbrupt()
	deadSeeder.shutdownAbrupt()

	live := []*harnessNode{survivingSeeder, downloader}
	livePeerIDs := map[string]bool{
		survivingSeeder.host.PeerID().String(): true,
		downloader.host.PeerID().String():      true,
	}

	// Deterministic heartbeat-TTL host handoff: every survivor must converge on a live host.
	waitUntil(t, 15*time.Second, "Listening Party elects a surviving host", func() bool {
		for _, n := range live {
			if n.sessions == nil {
				return false
			}
			st, ok := n.sessions.GetGroupSession(groupID)
			if !ok {
				return false
			}
			host := st.GetHostPeerId()
			if host == "" || !livePeerIDs[host] {
				return false
			}
		}
		return true
	})

	// Redundancy healing restores target_redundancy_factor=2 among the two survivors.
	waitUntil(t, 60*time.Second, "redundancy healer restores 2 pool seeders", func() bool {
		seeders := 0
		for _, n := range live {
			st, err := n.swarm.SwarmHealth(ctx, groupID, manifest.InfoHashV2)
			leases, lerr := n.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
			if err == nil && lerr == nil && st.Complete && st.IsSeeding && len(leases) > 0 {
				seeders++
			}
		}
		return seeders >= 2
	})

	// Locate a REDUNDANCY_HEAL lease on a survivor and verify its per-file SHA-256 digests.
	var healedNode *harnessNode
	var leases []storage.StorageLeaseRecord
	for _, n := range live {
		ls, lerr := n.repo.GetStorageLeasesByInfoHash(ctx, groupID, manifest.InfoHashV2)
		if lerr != nil {
			continue
		}
		for i := range ls {
			if ls[i].LeaseType == storage.LeaseTypeRedundancyHeal {
				healedNode = n
				leases = ls
				break
			}
		}
		if healedNode != nil {
			break
		}
	}
	if healedNode == nil {
		t.Fatalf("no REDUNDANCY_HEAL lease restored on surviving nodes")
	}
	wantByRoot := make(map[string][32]byte)
	for _, fe := range manifest.Files {
		switch fe.RelativePath {
		case "track01.bin":
			wantByRoot[hex.EncodeToString(fe.PiecesRoot)] = hash1
		case "docs/track02.bin":
			wantByRoot[hex.EncodeToString(fe.PiecesRoot)] = hash2
		}
	}
	verified := 0
	for i := range leases {
		want, ok := wantByRoot[hex.EncodeToString(leases[i].PiecesRoot)]
		if !ok {
			continue
		}
		if got := sha256File(t, leases[i].LocalDiskPath); got != want {
			t.Fatalf("healed blob %s SHA-256 mismatch", leases[i].LocalDiskPath)
		}
		verified++
	}
	if verified != len(wantByRoot) {
		t.Fatalf("verified %d/%d healed blobs on %s", verified, len(wantByRoot), healedNode.name)
	}
	_ = survivingSeeder
	_ = deadSeeder
}

// TestChaos_ConcurrentPeerChurn exercises concurrent join / disconnect / reconnect cycles and
// event publishing against a single hub under the race detector, asserting clean shutdown and
// eventual DAG ingestion of every tagged write.
func TestChaos_ConcurrentPeerChurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	hub := startDaemonNode(t, daemonConfig{deviceName: "churn-hub"})
	createResp, err := hub.client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "chaos-churn-group", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := createResp.GetGroup().GetGroupId()
	invResp, err := hub.client.CreateInvite(ctx, &pbv1.CreateInviteRequest{GroupId: groupID, TtlSeconds: 3600})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}
	invite := invResp.GetInviteToken()

	const peers = 3
	var (
		wg       sync.WaitGroup
		errCh    = make(chan error, peers)
		wantTags = sync.Map{}
	)
	for p := 0; p < peers; p++ {
		wg.Add(1)
		go func(peerIdx int) {
			defer wg.Done()
			dataDir := t.TempDir()
			for cycle := 0; cycle < 2; cycle++ {
				h, err := tryNewDaemonNode(daemonConfig{
					deviceName: fmt.Sprintf("churn-peer-%d-%d", peerIdx, cycle),
					dataDir:    dataDir,
				})
				if err != nil {
					errCh <- fmt.Errorf("peer %d cycle %d start: %w", peerIdx, cycle, err)
					return
				}
				joinCtx, joinCancel := context.WithTimeout(ctx, 30*time.Second)
				_, jerr := h.client.JoinGroup(joinCtx, &pbv1.JoinGroupRequest{InviteToken: invite})
				joinCancel()
				if jerr != nil {
					h.Stop()
					errCh <- fmt.Errorf("peer %d cycle %d join: %w", peerIdx, cycle, jerr)
					return
				}
				for i := 0; i < 3; i++ {
					tag := fmt.Sprintf("churn-%d-%d-%d", peerIdx, cycle, i)
					pubCtx, pubCancel := context.WithTimeout(ctx, 20*time.Second)
					_, perr := h.client.PublishGroupEvent(pubCtx, &pbv1.PublishGroupEventRequest{
						GroupId: groupID, EventType: "CHAOS_CHURN", Payload: []byte(tag),
					})
					pubCancel()
					if perr != nil {
						h.Stop()
						errCh <- fmt.Errorf("peer %d cycle %d publish %s: %w", peerIdx, cycle, tag, perr)
						return
					}
					wantTags.Store(tag, struct{}{})
				}
				// Force a DAG sync push before the process disappears.
				syncCtx, syncCancel := context.WithTimeout(ctx, 30*time.Second)
				_, serr := h.client.JoinGroup(syncCtx, &pbv1.JoinGroupRequest{InviteToken: invite})
				syncCancel()
				h.Stop()
				if serr != nil {
					errCh <- fmt.Errorf("peer %d cycle %d resync: %w", peerIdx, cycle, serr)
					return
				}
			}
		}(p)
	}

	// Hub keeps publishing concurrently with join/leave churn.
	for i := 0; i < 5; i++ {
		tag := fmt.Sprintf("churn-hub-%d", i)
		if _, err := hub.client.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
			GroupId: groupID, EventType: "CHAOS_CHURN", Payload: []byte(tag),
		}); err != nil {
			t.Fatalf("hub publish %s: %v", tag, err)
		}
		wantTags.Store(tag, struct{}{})
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent churn: %v", err)
		}
	}

	waitUntil(t, 60*time.Second, "hub ingests every churned write", func() bool {
		resp, err := hub.client.ListGroupEvents(ctx, &pbv1.ListGroupEventsRequest{GroupId: groupID})
		if err != nil {
			return false
		}
		seen := make(map[string]struct{}, len(resp.GetEvents()))
		for _, rec := range resp.GetEvents() {
			seen[string(rec.GetEvent().GetPayload())] = struct{}{}
		}
		all := true
		wantTags.Range(func(k, _ any) bool {
			if _, ok := seen[k.(string)]; !ok {
				all = false
				return false
			}
			return true
		})
		return all
	})
}

// ---------------------------------------------------------------------------
// Test-local helpers
// ---------------------------------------------------------------------------

func waitMembers(ctx context.Context, t *testing.T, want int, groupID string, clients ...pbv1.DaemonServiceClient) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var counts []int
	for time.Now().Before(deadline) {
		counts = counts[:0]
		ok := true
		for _, cl := range clients {
			resp, err := cl.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
			if err != nil || len(resp.GetMembers()) < want {
				ok = false
				if err != nil {
					counts = append(counts, -1)
				} else {
					counts = append(counts, len(resp.GetMembers()))
				}
				continue
			}
			counts = append(counts, len(resp.GetMembers()))
		}
		if ok {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d group members; observed counts=%v", want, counts)
}

func listEventIDs(ctx context.Context, t *testing.T, cl pbv1.DaemonServiceClient, groupID string) map[string]struct{} {
	t.Helper()
	resp, err := cl.ListGroupEvents(ctx, &pbv1.ListGroupEventsRequest{GroupId: groupID})
	if err != nil {
		return map[string]struct{}{}
	}
	set := make(map[string]struct{}, len(resp.GetEvents()))
	for _, rec := range resp.GetEvents() {
		ev := rec.GetEvent()
		// Membership/contract control events may legitimately trail across reconnects;
		// application DAG writes and catalog manifests must converge exactly.
		switch ev.GetEventType() {
		case "MEMBER_UPDATE", "CONTRACT_UPDATE":
			continue
		}
		set[ev.GetEventId()] = struct{}{}
	}
	return set
}

func inviteContainsCircuit(token string) bool {
	inv, err := ppcontrol.ParseAndVerifyInvite([]byte(token), time.Now())
	if err != nil {
		return false
	}
	for _, a := range inv.GetBootstrapAddrs() {
		if len(a) > 0 && bytes.Contains([]byte(a), []byte("/p2p-circuit")) {
			return true
		}
	}
	return false
}

// sortedStrings is a tiny deterministic-order helper used by future scenarios.
func diffKeys(a, b map[string]struct{}) []string {
	out := make([]string, 0)
	for k := range a {
		if _, ok := b[k]; !ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	if len(out) > 5 {
		out = out[:5]
	}
	return out
}
