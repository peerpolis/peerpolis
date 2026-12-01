package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startHermeticM9Node(t *testing.T, cfg Config) (*Node, pbv1.DaemonServiceClient) {
	t.Helper()
	ctx := context.Background()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = "127.0.0.1:0"
	}
	if cfg.HTTPStreamAddr == "" {
		cfg.HTTPStreamAddr = "127.0.0.1:0"
	}
	if len(cfg.P2PAddrs) == 0 {
		cfg.P2PAddrs = []string{"/ip4/127.0.0.1/tcp/0"}
	}
	if cfg.PrivateDirectAddr == "" {
		cfg.PrivateDirectAddr = "127.0.0.1:0"
	}
	if cfg.PublicListenAddr == "" {
		cfg.PublicListenAddr = "127.0.0.1:0"
	}
	if cfg.Passphrase == "" {
		cfg.Passphrase = "m9-hermetic-test-passphrase"
	}
	cfg.DisableMDNS = true
	cfg.DisableDHT = true
	cfg.DisableNAT = true
	cfg.DisablePublicBTNetwork = true
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	n, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("node.New(%s): %v", cfg.DeviceName, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("node.Start(%s): %v", cfg.DeviceName, err)
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = n.Stop(ctx)
		t.Fatalf("grpc.NewClient(%s): %v", cfg.DeviceName, err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = n.Stop(shutCtx)
	})
	return n, pbv1.NewDaemonServiceClient(conn)
}

// TestMilestone9_ThreeNodeListeningPartyAndHostHandoff proves Integration Test A:
// 3 hermetic pkg/node.Node instances in a private ISOLATED group join a Listening Party via gRPC,
// synchronize playback/seek/collaborative queue/reactions over encrypted GossipSub, and perform
// deterministic automatic host handoff on both clean leave and abrupt host disconnect.
func TestMilestone9_ThreeNodeListeningPartyAndHostHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	nodeA, clientA := startHermeticM9Node(t, Config{
		DeviceName:               "party-host-a",
		SessionHeartbeatInterval: 150 * time.Millisecond,
		SessionParticipantTTL:    750 * time.Millisecond,
	})
	nodeB, clientB := startHermeticM9Node(t, Config{
		DeviceName:               "party-peer-b",
		SessionHeartbeatInterval: 150 * time.Millisecond,
		SessionParticipantTTL:    750 * time.Millisecond,
	})
	nodeC, clientC := startHermeticM9Node(t, Config{
		DeviceName:               "party-peer-c",
		SessionHeartbeatInterval: 150 * time.Millisecond,
		SessionParticipantTTL:    750 * time.Millisecond,
	})

	// 1. Create a private group on Host A and invite Peer B and Peer C.
	createResp, err := clientA.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "m9-listening-party",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := createResp.GetGroup().GetGroupId()

	invResp, err := clientA.CreateInvite(ctx, &pbv1.CreateInviteRequest{
		GroupId:    groupID,
		TtlSeconds: 3600,
	})
	if err != nil {
		t.Fatalf("CreateInvite: %v", err)
	}

	if _, err := clientB.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invResp.GetInviteToken()}); err != nil {
		t.Fatalf("Peer B JoinGroup: %v", err)
	}
	if _, err := clientC.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: invResp.GetInviteToken()}); err != nil {
		t.Fatalf("Peer C JoinGroup: %v", err)
	}

	// Connect full mesh triangle so GossipSub /peerpolis/session/<group_id> propagates directly.
	if _, err := nodeB.host.ConnectMultiaddr(ctx, nodeA.P2PAddrs()[0]); err != nil {
		t.Fatalf("connect B->A: %v", err)
	}
	if _, err := nodeC.host.ConnectMultiaddr(ctx, nodeA.P2PAddrs()[0]); err != nil {
		t.Fatalf("connect C->A: %v", err)
	}
	if _, err := nodeC.host.ConnectMultiaddr(ctx, nodeB.P2PAddrs()[0]); err != nil {
		t.Fatalf("connect C->B: %v", err)
	}

	// Wait until all 3 nodes replicate all 3 group members in SQLite.
	waitUntil(t, 10*time.Second, "all 3 nodes see 3 group members", func() bool {
		for _, cl := range []pbv1.DaemonServiceClient{clientA, clientB, clientC} {
			resp, err := cl.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
			if err != nil || len(resp.GetMembers()) != 3 {
				return false
			}
		}
		return true
	})

	// 2. Host A joins session, sets active track, and starts playback (establishing version >= 2 and host=A).
	if _, err := clientA.JoinGroupSession(ctx, &pbv1.JoinGroupSessionRequest{
		GroupId:     groupID,
		DisplayName: "Alice (Host)",
	}); err != nil {
		t.Fatalf("Host A JoinGroupSession: %v", err)
	}

	track1Root := sha256.Sum256([]byte("so-what-track"))
	if _, err := clientA.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK,
			Track: &pbv1.SessionTrackRef{
				GroupId:    groupID,
				ManifestId: "manifest-so-what",
				PiecesRoot: track1Root[:],
				Title:      "So What",
				Artist:     "Miles Davis",
				Album:      "Kind of Blue",
				DurationMs: 562000,
			},
		},
	}); err != nil {
		t.Fatalf("Host A SET_TRACK: %v", err)
	}
	if _, err := clientA.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY,
		},
	}); err != nil {
		t.Fatalf("Host A PLAY: %v", err)
	}

	// 3. Peer B and Peer C join the Listening Party and open WatchGroupSession streams.
	if _, err := clientB.JoinGroupSession(ctx, &pbv1.JoinGroupSessionRequest{
		GroupId:     groupID,
		DisplayName: "Bob",
	}); err != nil {
		t.Fatalf("Peer B JoinGroupSession: %v", err)
	}
	if _, err := clientC.JoinGroupSession(ctx, &pbv1.JoinGroupSessionRequest{
		GroupId:     groupID,
		DisplayName: "Carol",
	}); err != nil {
		t.Fatalf("Peer C JoinGroupSession: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchC, err := clientC.WatchGroupSession(watchCtx, &pbv1.WatchGroupSessionRequest{GroupId: groupID})
	if err != nil {
		t.Fatalf("Peer C WatchGroupSession: %v", err)
	}
	var (
		evMu        sync.Mutex
		sawReaction bool
		sawHostChg  bool
	)
	go func() {
		for {
			ev, rerr := watchC.Recv()
			if rerr != nil {
				return
			}
			evMu.Lock()
			if ev.GetKind() == pbv1.SessionEventKind_SESSION_EVENT_KIND_REACTION && ev.GetCommand().GetReactionEmoji() == "fire" {
				sawReaction = true
			}
			if ev.GetKind() == pbv1.SessionEventKind_SESSION_EVENT_KIND_HOST_CHANGED {
				sawHostChg = true
			}
			evMu.Unlock()
		}
	}()

	// Wait for all 3 peers to converge on initial playback state and 3 participants.
	waitUntil(t, 10*time.Second, "all 3 peers converge on Host A playing So What with 3 participants", func() bool {
		for _, cl := range []pbv1.DaemonServiceClient{clientA, clientB, clientC} {
			resp, err := cl.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
			if err != nil || !resp.GetActive() {
				return false
			}
			st := resp.GetState()
			if st.GetHostPeerId() != nodeA.PeerID() || !st.GetIsPlaying() ||
				st.GetActiveTrack().GetTitle() != "So What" || len(st.GetParticipants()) != 3 {
				return false
			}
		}
		return true
	})

	// 4. Host A seeks to 42000ms; Peer B appends to collaborative queue and emits a reaction.
	if _, err := clientA.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type:       pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK,
			PositionMs: 42000,
		},
	}); err != nil {
		t.Fatalf("Host A SEEK: %v", err)
	}

	// Wait for Peer B to observe Host A's SEEK before appending to the collaborative queue.
	waitUntil(t, 5*time.Second, "Peer B observes SEEK at 42000ms", func() bool {
		resp, err := clientB.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
		return err == nil && resp.GetState().GetReferencePosMs() == 42000
	})

	track2Root := sha256.Sum256([]byte("blue-in-green-track"))
	if _, err := clientB.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_ADD,
			Track: &pbv1.SessionTrackRef{
				GroupId:    groupID,
				ManifestId: "manifest-blue-in-green",
				PiecesRoot: track2Root[:],
				Title:      "Blue in Green",
				Artist:     "Miles Davis",
				DurationMs: 327000,
			},
		},
	}); err != nil {
		t.Fatalf("Peer B QUEUE_ADD: %v", err)
	}
	if _, err := clientB.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type:          pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION,
			ReactionEmoji: "fire",
			ReactionText:  "queued next!",
		},
	}); err != nil {
		t.Fatalf("Peer B REACTION: %v", err)
	}

	// Verify all 3 nodes converge to identical SessionState + Peer C watched the reaction.
	waitUntil(t, 10*time.Second, "all 3 nodes converge on seek + collaborative queue + reaction", func() bool {
		var refVer uint64
		for i, cl := range []pbv1.DaemonServiceClient{clientA, clientB, clientC} {
			resp, err := cl.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
			if err != nil || !resp.GetActive() {
				return false
			}
			st := resp.GetState()
			if st.GetHostPeerId() != nodeA.PeerID() || !st.GetIsPlaying() ||
				st.GetReferencePosMs() != 42000 || st.GetActiveTrack().GetTitle() != "So What" ||
				len(st.GetQueue()) != 1 || st.GetQueue()[0].GetTitle() != "Blue in Green" {
				return false
			}
			if i == 0 {
				refVer = st.GetVersion()
			} else if st.GetVersion() != refVer {
				return false
			}
		}
		evMu.Lock()
		gotReact := sawReaction
		evMu.Unlock()
		return gotReact
	})

	// 5. Host A leaves cleanly -> deterministic handoff elects min(peerB, peerC).
	if _, err := clientA.LeaveGroupSession(ctx, &pbv1.LeaveGroupSessionRequest{GroupId: groupID}); err != nil {
		t.Fatalf("Host A LeaveGroupSession: %v", err)
	}

	expectedNextHost := nodeB.PeerID()
	nextHostClient := clientB
	nextHostNode := nodeB
	otherClient := clientC
	otherPeerID := nodeC.PeerID()
	if nodeC.PeerID() < nodeB.PeerID() {
		expectedNextHost = nodeC.PeerID()
		nextHostClient = clientC
		nextHostNode = nodeC
		otherClient = clientB
		otherPeerID = nodeB.PeerID()
	}

	waitUntil(t, 10*time.Second, "automatic deterministic host handoff to "+expectedNextHost, func() bool {
		for _, cl := range []pbv1.DaemonServiceClient{clientB, clientC} {
			resp, err := cl.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
			if err != nil || !resp.GetActive() {
				return false
			}
			st := resp.GetState()
			if st.GetHostPeerId() != expectedNextHost || len(st.GetParticipants()) != 2 {
				return false
			}
		}
		evMu.Lock()
		gotHostChg := sawHostChg
		evMu.Unlock()
		return gotHostChg
	})

	// Verify the newly elected host can execute host-only playback commands and both remaining peers converge.
	if _, err := nextHostClient.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_NEXT,
		},
	}); err != nil {
		t.Fatalf("new host QUEUE_NEXT: %v", err)
	}
	if _, err := nextHostClient.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PAUSE,
		},
	}); err != nil {
		t.Fatalf("new host PAUSE: %v", err)
	}

	waitUntil(t, 10*time.Second, "remaining peers converge on new host QUEUE_NEXT + PAUSE", func() bool {
		for _, cl := range []pbv1.DaemonServiceClient{clientB, clientC} {
			resp, err := cl.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
			if err != nil || !resp.GetActive() {
				return false
			}
			st := resp.GetState()
			if st.GetHostPeerId() != expectedNextHost || st.GetIsPlaying() ||
				st.GetActiveTrack().GetTitle() != "Blue in Green" || len(st.GetQueue()) != 0 {
				return false
			}
		}
		return true
	})

	// 6. Simulate abrupt host disappearance (Stop) -> remaining peer takes over via heartbeat TTL expiry.
	stopCtx, stopCancel := context.WithTimeout(ctx, 5*time.Second)
	_ = nextHostNode.Stop(stopCtx)
	stopCancel()

	waitUntil(t, 10*time.Second, "heartbeat TTL handoff to sole remaining peer "+otherPeerID, func() bool {
		resp, err := otherClient.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
		return err == nil && resp.GetActive() &&
			resp.GetState().GetHostPeerId() == otherPeerID &&
			len(resp.GetState().GetParticipants()) == 1
	})

	if _, err := otherClient.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
		GroupId: groupID,
		Command: &pbv1.SessionCommand{
			Type: pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY,
		},
	}); err != nil {
		t.Fatalf("final surviving host PLAY: %v", err)
	}
}

// TestMilestone9_StremioAddonBridge proves Integration Test B:
// Opt-in loopback-only Stremio Addon Protocol v3 HTTP bridge serves valid manifest.json,
// catalog (browse + search), and stream JSON endpoints backed by local FTS5 private group
// catalogs, resolving directly to working HTTP 200/206 Range stream URLs with exact SHA-256 bytes,
// while rejecting invalid/missing tokens (401/403) and returning 404 when disabled.
func TestMilestone9_StremioAddonBridge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Disabled node returns 404 on /stremio/* and reports enabled=false via gRPC.
	nodeDisabled, clientDisabled := startHermeticM9Node(t, Config{
		DeviceName: "m9-stremio-disabled",
	})
	infoOff, err := clientDisabled.GetStremioBridgeInfo(ctx, &pbv1.GetStremioBridgeInfoRequest{})
	if err != nil {
		t.Fatalf("GetStremioBridgeInfo (disabled): %v", err)
	}
	if infoOff.GetEnabled() || infoOff.GetManifestUrl() != "" {
		t.Fatalf("expected disabled Stremio bridge, got %+v", infoOff)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}
	resp404, err := httpClient.Get(nodeDisabled.StreamBaseURL() + "/stremio/anytoken/manifest.json")
	if err != nil {
		t.Fatalf("GET disabled stremio: %v", err)
	}
	_ = resp404.Body.Close()
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("disabled stremio status=%d, want 404", resp404.StatusCode)
	}

	// 2. Enabled loopback node with auto-generated high-entropy token.
	nodeOn, clientOn := startHermeticM9Node(t, Config{
		DeviceName:          "m9-stremio-enabled",
		EnableStremioBridge: true,
	})
	infoOn, err := clientOn.GetStremioBridgeInfo(ctx, &pbv1.GetStremioBridgeInfoRequest{})
	if err != nil {
		t.Fatalf("GetStremioBridgeInfo (enabled): %v", err)
	}
	if !infoOn.GetEnabled() || !strings.HasPrefix(infoOn.GetManifestUrl(), "http://127.0.0.1:") ||
		!strings.HasSuffix(infoOn.GetManifestUrl(), "/manifest.json") {
		t.Fatalf("unexpected enabled Stremio info: %+v", infoOn)
	}
	if infoOn.GetManifestUrl() != nodeOn.StremioManifestURL() {
		t.Fatalf("gRPC manifest_url %q != Node.StremioManifestURL() %q", infoOn.GetManifestUrl(), nodeOn.StremioManifestURL())
	}

	// 3. Share a deterministic 128 KiB media fixture into a private ISOLATED group.
	grpResp, err := clientOn.CreateGroup(ctx, &pbv1.CreateGroupRequest{
		Name: "Cinema Vault",
		Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	groupID := grpResp.GetGroup().GetGroupId()

	fixtureBytes := make([]byte, 128*1024)
	for i := range fixtureBytes {
		fixtureBytes[i] = byte((i*73 + 19) & 0xff)
	}
	fixtureSum := sha256.Sum256(fixtureBytes)
	fixtureSHA := hex.EncodeToString(fixtureSum[:])

	mediaFile := filepath.Join(t.TempDir(), "Big.Buck.Bunny.2008.mp4")
	if err := os.WriteFile(mediaFile, fixtureBytes, 0o600); err != nil {
		t.Fatalf("write media fixture: %v", err)
	}

	shareResp, err := clientOn.AddShare(ctx, &pbv1.AddShareRequest{
		GroupId:         groupID,
		LocalPath:       mediaFile,
		Title:           "Big Buck Bunny",
		SwarmVisibility: pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
	})
	if err != nil {
		t.Fatalf("AddShare: %v", err)
	}
	piecesRootHex := hex.EncodeToString(shareResp.GetManifest().GetFiles()[0].GetPiecesRoot())

	// 4. Verify missing token -> 401 and invalid token -> 403.
	resp401, err := httpClient.Get(nodeOn.StreamBaseURL() + "/stremio/manifest.json")
	if err != nil {
		t.Fatalf("GET missing token: %v", err)
	}
	_ = resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing token status=%d, want 401", resp401.StatusCode)
	}

	resp403, err := httpClient.Get(nodeOn.StreamBaseURL() + "/stremio/invalid-token-xyz/manifest.json")
	if err != nil {
		t.Fatalf("GET invalid token: %v", err)
	}
	_ = resp403.Body.Close()
	if resp403.StatusCode != http.StatusForbidden {
		t.Fatalf("invalid token status=%d, want 403", resp403.StatusCode)
	}

	// 5. Fetch manifest.json and assert valid Stremio v3 structure + loopback CORS.
	respMan, err := httpClient.Get(infoOn.GetManifestUrl())
	if err != nil {
		t.Fatalf("GET manifest.json: %v", err)
	}
	manBody, _ := io.ReadAll(respMan.Body)
	_ = respMan.Body.Close()
	if respMan.StatusCode != http.StatusOK {
		t.Fatalf("manifest.json status=%d, want 200", respMan.StatusCode)
	}
	if respMan.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("manifest.json CORS=%q, want *", respMan.Header.Get("Access-Control-Allow-Origin"))
	}
	var man map[string]any
	if err := json.Unmarshal(manBody, &man); err != nil {
		t.Fatalf("decode manifest.json: %v", err)
	}
	if man["id"] == "" || man["version"] == "" || man["name"] == "" {
		t.Fatalf("incomplete Stremio manifest: %+v", man)
	}

	// 6. Fetch catalog browse and catalog search endpoints.
	var itemID string
	for _, catURL := range []string{
		infoOn.GetBaseUrl() + "/catalog/movie/peerpolis-movies.json",
		infoOn.GetBaseUrl() + "/catalog/movie/peerpolis-movies/search=Bunny.json",
	} {
		respCat, err := httpClient.Get(catURL)
		if err != nil {
			t.Fatalf("GET %s: %v", catURL, err)
		}
		body, _ := io.ReadAll(respCat.Body)
		_ = respCat.Body.Close()
		if respCat.StatusCode != http.StatusOK {
			t.Fatalf("%s status=%d, want 200", catURL, respCat.StatusCode)
		}
		var parsed struct {
			Metas []struct {
				ID   string `json:"id"`
				Type string `json:"type"`
				Name string `json:"name"`
			} `json:"metas"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			t.Fatalf("decode %s: %v", catURL, err)
		}
		if len(parsed.Metas) != 1 || !strings.Contains(parsed.Metas[0].Name, "Bunny") {
			t.Fatalf("%s unexpected metas: %+v", catURL, parsed.Metas)
		}
		itemID = parsed.Metas[0].ID
	}

	// 7. Resolve stream JSON endpoint and verify returned loopback Range stream URL serves 200 & 206 with exact SHA-256.
	respSt, err := httpClient.Get(infoOn.GetBaseUrl() + "/stream/movie/" + itemID + ".json")
	if err != nil {
		t.Fatalf("GET stream json: %v", err)
	}
	stBody, _ := io.ReadAll(respSt.Body)
	_ = respSt.Body.Close()
	if respSt.StatusCode != http.StatusOK {
		t.Fatalf("stream json status=%d, want 200", respSt.StatusCode)
	}
	var stParsed struct {
		Streams []struct {
			Name  string `json:"name"`
			Title string `json:"title"`
			URL   string `json:"url"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(stBody, &stParsed); err != nil {
		t.Fatalf("decode stream json: %v", err)
	}
	if len(stParsed.Streams) != 1 {
		t.Fatalf("expected 1 stream, got %+v", stParsed.Streams)
	}
	streamObj := stParsed.Streams[0]
	wantSuffix := "/stream/" + groupID + "/" + piecesRootHex
	if !strings.HasPrefix(streamObj.URL, "http://127.0.0.1:") || !strings.HasSuffix(streamObj.URL, wantSuffix) {
		t.Fatalf("unexpected stream URL %q, want suffix %q", streamObj.URL, wantSuffix)
	}
	if !strings.Contains(streamObj.Title, "Cinema Vault") || !strings.Contains(streamObj.Title, "SWARM_VISIBILITY_ISOLATED") {
		t.Fatalf("stream title missing group/visibility metadata: %q", streamObj.Title)
	}

	// Full 200 GET over the Stremio-returned loopback stream URL.
	resp200, err := httpClient.Get(streamObj.URL)
	if err != nil {
		t.Fatalf("GET stream 200: %v", err)
	}
	gotFull, _ := io.ReadAll(resp200.Body)
	_ = resp200.Body.Close()
	if resp200.StatusCode != http.StatusOK {
		t.Fatalf("stream GET status=%d, want 200", resp200.StatusCode)
	}
	gotSum := sha256.Sum256(gotFull)
	if hex.EncodeToString(gotSum[:]) != fixtureSHA {
		t.Fatalf("stream 200 SHA-256 mismatch: got %s, want %s", hex.EncodeToString(gotSum[:]), fixtureSHA)
	}

	// Partial 206 Range GET over the Stremio-returned loopback stream URL.
	req206, _ := http.NewRequest(http.MethodGet, streamObj.URL, nil)
	req206.Header.Set("Range", "bytes=16384-20479")
	resp206, err := httpClient.Do(req206)
	if err != nil {
		t.Fatalf("GET stream 206: %v", err)
	}
	gotRange, _ := io.ReadAll(resp206.Body)
	_ = resp206.Body.Close()
	if resp206.StatusCode != http.StatusPartialContent {
		t.Fatalf("stream Range status=%d, want 206", resp206.StatusCode)
	}
	if !bytes.Equal(gotRange, fixtureBytes[16384:20480]) {
		t.Fatalf("stream Range bytes mismatch (len=%d)", len(gotRange))
	}
}
