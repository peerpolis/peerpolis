package chaos_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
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

	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/control"
	libp2pnet "github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcontrol "github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/session"
	"github.com/peerpolis/peerpolis/internal/storage"
	"github.com/peerpolis/peerpolis/pkg/node"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ---------------------------------------------------------------------------
// Dynamic connection gater (direct dial / accept partition emulation)
// ---------------------------------------------------------------------------

type chaosGater struct {
	mu      sync.RWMutex
	blocked map[peer.ID]struct{}
}

var _ connmgr.ConnectionGater = (*chaosGater)(nil)

func newChaosGater() *chaosGater {
	return &chaosGater{blocked: make(map[peer.ID]struct{})}
}

func (g *chaosGater) Block(id peer.ID) {
	g.mu.Lock()
	g.blocked[id] = struct{}{}
	g.mu.Unlock()
}

func (g *chaosGater) Unblock(id peer.ID) {
	g.mu.Lock()
	delete(g.blocked, id)
	g.mu.Unlock()
}

func (g *chaosGater) isBlocked(id peer.ID) bool {
	g.mu.RLock()
	_, ok := g.blocked[id]
	g.mu.RUnlock()
	return ok
}

func hasCircuit(addr ma.Multiaddr) bool {
	if addr == nil {
		return false
	}
	_, err := addr.ValueForProtocol(ma.P_CIRCUIT)
	return err == nil
}

func (g *chaosGater) InterceptPeerDial(peer.ID) bool { return true }

func (g *chaosGater) InterceptAddrDial(p peer.ID, addr ma.Multiaddr) bool {
	return !g.isBlocked(p) || hasCircuit(addr)
}

func (g *chaosGater) InterceptAccept(libp2pnet.ConnMultiaddrs) bool { return true }

func (g *chaosGater) InterceptSecured(_ libp2pnet.Direction, p peer.ID, addrs libp2pnet.ConnMultiaddrs) bool {
	return !g.isBlocked(p) || hasCircuit(addrs.RemoteMultiaddr())
}

func (g *chaosGater) InterceptUpgraded(libp2pnet.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

// ---------------------------------------------------------------------------
// In-process full-stack data-plane/contract harness node
// ---------------------------------------------------------------------------

type harnessGroupCtx struct{ gm *ppcontrol.GroupManager }

func (a *harnessGroupCtx) GetGroupContext(ctx context.Context, groupID string) (*data.GroupContext, error) {
	g, c, err := a.gm.GetGroupAndContract(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return &data.GroupContext{GroupID: g.GroupID, Tier: g.Tier, GroupSecret: g.GroupSecret, Contract: c}, nil
}

type harnessControl struct{ gm *ppcontrol.GroupManager }

func (a *harnessControl) OnlineGroupUsers(ctx context.Context, groupID string) ([]string, error) {
	return a.gm.OnlineGroupUsers(ctx, groupID)
}

func (a *harnessControl) ObservedSeeders(groupID string, infoHashV2 []byte, maxAge time.Duration) []contract.ObservedSeeder {
	raw := a.gm.ObservedSeeders(groupID, infoHashV2, maxAge)
	out := make([]contract.ObservedSeeder, 0, len(raw))
	for _, r := range raw {
		out = append(out, contract.ObservedSeeder{
			GroupID: r.GroupID, InfoHashV2: r.InfoHashV2, PeerID: r.PeerID,
			UserID: r.UserID, DirectAddrs: r.DirectAddrs, Timestamp: r.Timestamp,
		})
	}
	return out
}

func (a *harnessControl) PeerUserID(peerID string) (string, bool) { return a.gm.PeerUserID(peerID) }
func (a *harnessControl) UserPeerIDs(userID string) []string      { return a.gm.UserPeerIDs(userID) }
func (a *harnessControl) PublishEvent(ctx context.Context, groupID, eventType string, payload []byte) (*pbv1.GroupEvent, error) {
	return a.gm.PublishEvent(ctx, groupID, eventType, payload)
}

type harnessSwarmHandle struct{ h data.SwarmHandle }

func (a *harnessSwarmHandle) WaitComplete(ctx context.Context) error { return a.h.WaitComplete(ctx) }
func (a *harnessSwarmHandle) Stats() contract.SwarmHealthSnapshot {
	return toHealthSnapshot(a.h.Stats())
}

type harnessSwarm struct{ engine *data.SwarmEngine }

func (a *harnessSwarm) EnsurePoolSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) (contract.PoolSwarmHandle, error) {
	h, err := a.engine.EnsurePoolSwarm(ctx, groupID, manifest, destDir)
	if err != nil {
		return nil, err
	}
	return &harnessSwarmHandle{h: h}, nil
}

func (a *harnessSwarm) AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, libp2pPeerID string, directAddrs []string, isSeeder bool) error {
	return a.engine.AddGroupPeer(ctx, groupID, infoHashV2, data.PeerEndpoint{
		Libp2pPeerID: libp2pPeerID, DirectAddrs: directAddrs, IsSeeder: isSeeder,
	})
}

func (a *harnessSwarm) DropSwarm(ctx context.Context, groupID string, infoHashV2 []byte, deleteData bool) error {
	return a.engine.DropSwarm(ctx, groupID, infoHashV2, deleteData)
}

func (a *harnessSwarm) SwarmHealth(ctx context.Context, groupID string, infoHashV2 []byte) (contract.SwarmHealthSnapshot, error) {
	st, err := a.engine.SwarmHealth(ctx, groupID, infoHashV2)
	if err != nil {
		return contract.SwarmHealthSnapshot{}, err
	}
	return toHealthSnapshot(st), nil
}

func (a *harnessSwarm) DedupBlobPath(piecesRoot []byte) (string, bool) {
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

func (a *harnessSwarm) ReadDedupBlock(piecesRoot []byte, blockIndex uint32) ([]byte, error) {
	ds := a.engine.DedupStore()
	if ds == nil {
		return nil, os.ErrNotExist
	}
	return ds.ReadBlockFromDisk(piecesRoot, blockIndex)
}

func toHealthSnapshot(st data.SwarmStats) contract.SwarmHealthSnapshot {
	return contract.SwarmHealthSnapshot{
		GroupID: st.GroupID, InfoHashV2Hex: st.InfoHashV2Hex,
		TotalBytes: st.TotalBytes, CompletedBytes: st.CompletedBytes,
		BytesUploaded: st.BytesUploaded, BytesDownloaded: st.BytesDownloaded,
		ActivePeers: st.ActivePeers, ConnectedSeeders: st.ConnectedSeeders,
		IsSeeding: st.IsSeeding, Complete: st.Complete,
	}
}

type harnessSessionDir struct{ repo *storage.Repository }

func (a *harnessSessionDir) GetGroup(ctx context.Context, groupID string) (*storage.GroupRecord, error) {
	return a.repo.GetGroup(ctx, groupID)
}

func (a *harnessSessionDir) IsGroupMember(ctx context.Context, groupID, userID string) (bool, error) {
	_, err := a.repo.GetGroupMember(ctx, groupID, userID)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, storage.ErrNotFound) {
		return false, nil
	}
	return false, err
}

func (a *harnessSessionDir) IsDeviceRevoked(ctx context.Context, deviceID string, nodePubKey, devicePubKey []byte) (bool, error) {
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

type harnessNode struct {
	name      string
	identity  *ppcrypto.Identity
	db        *storage.DB
	repo      *storage.Repository
	host      *ppcontrol.Host
	groups    *ppcontrol.GroupManager
	auth      *data.AuthTransport
	dedup     *data.DedupStore
	swarm     *data.SwarmEngine
	contracts *contract.Engine
	sessions  *session.Manager // nil when not enabled

	cancel   context.CancelFunc
	stopOnce sync.Once
}

func startHarnessNode(t *testing.T, name string, gater connmgr.ConnectionGater, enableSessions bool, hb, ttl time.Duration) *harnessNode {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	baseDir := filepath.Join(t.TempDir(), name)
	paths, err := config.ResolvePaths(baseDir)
	if err != nil {
		cancel()
		t.Fatalf("%s ResolvePaths: %v", name, err)
	}
	if err := paths.EnsureDirs(); err != nil {
		cancel()
		t.Fatalf("%s EnsureDirs: %v", name, err)
	}

	id, err := ppcrypto.GenerateIdentity(name, time.Now().UTC(), 0)
	if err != nil {
		cancel()
		t.Fatalf("%s GenerateIdentity: %v", name, err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		cancel()
		t.Fatalf("%s storage.Open: %v", name, err)
	}
	repo := storage.NewRepository(db)

	h, err := ppcontrol.NewHost(ctx, id, ppcontrol.HostConfig{
		ListenAddrs:     []string{"/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:      false,
		EnableDHT:       false,
		EnableNAT:       false,
		ConnectionGater: gater,
		Logger:          logger,
	})
	if err != nil {
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewHost: %v", name, err)
	}

	gm, err := ppcontrol.NewGroupManager(ctx, h, repo, ppcontrol.GroupManagerConfig{
		AutoEnsureSelfGroup: false,
		Logger:              logger,
	})
	if err != nil {
		_ = h.Close()
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewGroupManager: %v", name, err)
	}

	auth, err := data.NewAuthTransport(h.Raw(), data.AuthTransportConfig{
		DirectListenAddr: "127.0.0.1:0",
		Logger:           logger,
	})
	if err != nil {
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewAuthTransport: %v", name, err)
	}

	dedup, err := data.NewDedupStore(paths.GroupPoolDir)
	if err != nil {
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewDedupStore: %v", name, err)
	}

	swarm, err := data.NewSwarmEngine(data.SwarmEngineConfig{
		Identity:             id,
		ManifestsDir:         paths.ManifestsDir,
		StreamCacheDir:       paths.StreamCacheDir,
		DedupStore:           dedup,
		Auth:                 auth,
		Groups:               &harnessGroupCtx{gm: gm},
		PublishPEX:           gm.PublishPrivatePEX,
		PublicListenAddr:     "127.0.0.1:0",
		EnablePublicDHT:      false,
		EnablePublicTrackers: false,
		EnablePublicPEX:      false,
		DisablePublicUTP:     true,
		DisablePublicIPv6:    true,
		Logger:               logger,
	})
	if err != nil {
		_ = dedup.Close()
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewSwarmEngine: %v", name, err)
	}

	gm.SetPrivatePEXHandler(func(pctx context.Context, ann *pbv1.PrivatePEXAnnouncement) {
		_ = swarm.AddGroupPeer(pctx, ann.GroupId, ann.InfoHashV2, data.PeerEndpoint{
			Libp2pPeerID: ann.Libp2PPeerId, DirectAddrs: ann.DirectAddrs, IsSeeder: ann.IsSeeder,
		})
	})

	ce, err := contract.NewEngine(
		h.Raw(),
		id,
		repo,
		&harnessControl{gm: gm},
		&harnessSwarm{engine: swarm},
		contract.EngineConfig{
			GroupPoolDir:      paths.GroupPoolDir,
			ReconcileInterval: 200 * time.Millisecond,
			AuditTimeout:      3 * time.Second,
			PEXSeedTTL:        2 * time.Hour,
			Logger:            logger,
		},
	)
	if err != nil {
		_ = swarm.Close()
		_ = dedup.Close()
		_ = auth.Close()
		_ = gm.Close()
		_ = h.Close()
		_ = db.Close(context.Background())
		cancel()
		t.Fatalf("%s NewEngine: %v", name, err)
	}
	gm.SetEventHook(ce.HandleGroupEvent)
	auth.SetPeerAdmissionFunc(ce.ValidatePeerDownloadAllowed)
	go func() { _ = ce.Start(ctx) }()

	var sess *session.Manager
	if enableSessions {
		sess, err = session.NewManager(h.PubSub(), h.PeerID(), id, &harnessSessionDir{repo: repo}, session.ManagerConfig{
			HeartbeatInterval: hb,
			ParticipantTTL:    ttl,
			Logger:            logger,
		})
		if err != nil {
			ce.Close()
			_ = swarm.Close()
			_ = dedup.Close()
			_ = auth.Close()
			_ = gm.Close()
			_ = h.Close()
			_ = db.Close(context.Background())
			cancel()
			t.Fatalf("%s NewManager(session): %v", name, err)
		}
		go func() { _ = sess.Run(ctx) }()
	}

	n := &harnessNode{
		name: name, identity: id, db: db, repo: repo, host: h, groups: gm,
		auth: auth, dedup: dedup, swarm: swarm, contracts: ce, sessions: sess, cancel: cancel,
	}
	t.Cleanup(func() { n.shutdown() })
	return n
}

func (n *harnessNode) shutdown() {
	n.stopOnce.Do(func() {
		if n.cancel != nil {
			n.cancel()
		}
		if n.sessions != nil {
			_ = n.sessions.Close()
			n.sessions = nil
		}
		if n.contracts != nil {
			n.contracts.Close()
			n.contracts = nil
		}
		if n.swarm != nil {
			_ = n.swarm.Close()
			n.swarm = nil
		}
		if n.dedup != nil {
			_ = n.dedup.Close()
			n.dedup = nil
		}
		if n.auth != nil {
			_ = n.auth.Close()
			n.auth = nil
		}
		if n.groups != nil {
			_ = n.groups.Close()
			n.groups = nil
		}
		if n.host != nil {
			_ = n.host.Close()
			n.host = nil
		}
		if n.db != nil {
			_ = n.db.Close(context.Background())
			n.db = nil
		}
	})
}

// shutdownAbrupt drops the libp2p host first so no LEAVE/heartbeat can be broadcast,
// emulating a SIGKILLed peer from the perspective of the surviving mesh.
func (n *harnessNode) shutdownAbrupt() {
	n.stopOnce.Do(func() {
		if n.cancel != nil {
			n.cancel()
		}
		if n.host != nil {
			_ = n.host.Close()
			n.host = nil
		}
		if n.sessions != nil {
			_ = n.sessions.Close()
			n.sessions = nil
		}
		if n.contracts != nil {
			n.contracts.Close()
			n.contracts = nil
		}
		if n.swarm != nil {
			_ = n.swarm.Close()
			n.swarm = nil
		}
		if n.dedup != nil {
			_ = n.dedup.Close()
			n.dedup = nil
		}
		if n.auth != nil {
			_ = n.auth.Close()
			n.auth = nil
		}
		if n.groups != nil {
			_ = n.groups.Close()
			n.groups = nil
		}
		if n.db != nil {
			_ = n.db.Close(context.Background())
			n.db = nil
		}
	})
}

func connectHarnessMesh(t *testing.T, groupID string, nodes ...*harnessNode) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < len(nodes); i++ {
		for j := i + 1; j < len(nodes); j++ {
			if nodes[i].host == nil || nodes[j].host == nil {
				continue
			}
			addrs := nodes[j].host.FullAddrs()
			if len(addrs) == 0 {
				t.Fatalf("%s has no listen addrs", nodes[j].name)
			}
			pid, err := nodes[i].host.ConnectMultiaddr(ctx, addrs[0])
			if err != nil {
				t.Fatalf("connect %s -> %s: %v", nodes[i].name, nodes[j].name, err)
			}
			if groupID != "" {
				if err := nodes[i].groups.SyncGroupWithPeer(ctx, groupID, pid); err != nil {
					t.Fatalf("sync %s <-> %s: %v", nodes[i].name, nodes[j].name, err)
				}
			}
		}
	}
	if groupID != "" {
		for _, n := range nodes {
			if n.groups == nil {
				continue
			}
			waitUntil(t, 10*time.Second, n.name+" gossipsub topic peers", func() bool {
				p, err := n.groups.ActiveGroupPeers(ctx, groupID)
				return err == nil && len(p) >= 1
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Generic assertions & helpers
// ---------------------------------------------------------------------------

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func writeRandomFile(t *testing.T, path string, size int) ([]byte, [32]byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	buf := make([]byte, size)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("read random bytes: %v", err)
	}
	if err := os.WriteFile(path, buf, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return buf, sha256.Sum256(buf)
}

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return sha256.Sum256(b)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// startDaemonNode starts a hermetic pkg/node daemon with loopback-only listeners.
func startDaemonNode(t *testing.T, cfg daemonConfig) *daemonHandle {
	t.Helper()
	return newDaemonNode(t, cfg)
}

type daemonConfig struct {
	deviceName               string
	dataDir                  string
	gater                    connmgr.ConnectionGater
	relayAddrs               []string
	forcePrivateReachability bool
	sessionHeartbeat         time.Duration
	sessionTTL               time.Duration
}

type daemonHandle struct {
	node   *node.Node
	client pbv1.DaemonServiceClient
	conn   *grpc.ClientConn
}

func newDaemonNode(t *testing.T, cfg daemonConfig) *daemonHandle {
	t.Helper()
	if cfg.dataDir == "" {
		cfg.dataDir = t.TempDir()
	}
	h, err := tryNewDaemonNode(cfg)
	if err != nil {
		t.Fatalf("%s: %v", cfg.deviceName, err)
	}
	t.Cleanup(func() { h.Stop() })
	return h
}

func tryNewDaemonNode(cfg daemonConfig) (*daemonHandle, error) {
	ctx := context.Background()
	if cfg.deviceName == "" {
		cfg.deviceName = "chaos-node"
	}
	if cfg.dataDir == "" {
		return nil, errors.New("chaos daemon: data dir is required")
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	n, err := node.New(ctx, node.Config{
		DataDir:                  cfg.dataDir,
		GRPCAddr:                 "127.0.0.1:0",
		HTTPStreamAddr:           "127.0.0.1:0",
		P2PAddrs:                 []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:        "127.0.0.1:0",
		PublicListenAddr:         "127.0.0.1:0",
		DeviceName:               cfg.deviceName,
		Passphrase:               "chaos-hermetic-test-passphrase",
		DisableMDNS:              true,
		DisableDHT:               true,
		DisableNAT:               !cfg.forcePrivateReachability,
		DisablePublicBTNetwork:   true,
		RelayAddrs:               cfg.relayAddrs,
		ForceReachability:        reachabilityMode(cfg.forcePrivateReachability),
		ConnectionGater:          cfg.gater,
		SessionHeartbeatInterval: cfg.sessionHeartbeat,
		SessionParticipantTTL:    cfg.sessionTTL,
		Logger:                   logger,
	})
	if err != nil {
		return nil, fmt.Errorf("%s node.New: %w", cfg.deviceName, err)
	}
	if err := n.Start(ctx); err != nil {
		_ = n.Stop(context.Background())
		return nil, fmt.Errorf("%s node.Start: %w", cfg.deviceName, err)
	}

	conn, err := grpc.NewClient("passthrough:///"+n.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = n.Stop(context.Background())
		return nil, fmt.Errorf("%s grpc.NewClient: %w", cfg.deviceName, err)
	}
	return &daemonHandle{node: n, client: pbv1.NewDaemonServiceClient(conn), conn: conn}, nil
}

func reachabilityMode(private bool) ppnet.ReachabilityMode {
	if private {
		return ppnet.ReachabilityPrivate
	}
	return ppnet.ReachabilityAuto
}

func (h *daemonHandle) Stop() {
	if h == nil {
		return
	}
	if h.conn != nil {
		_ = h.conn.Close()
		h.conn = nil
	}
	if h.node != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = h.node.Stop(shutCtx)
		h.node = nil
	}
}

func (h *daemonHandle) PeerID() string {
	if h.node == nil {
		return ""
	}
	return h.node.PeerID()
}

func (h *daemonHandle) P2PAddrs() []string {
	if h.node == nil {
		return nil
	}
	return h.node.P2PAddrs()
}

func (h *daemonHandle) GRPCAddr() string {
	if h.node == nil {
		return ""
	}
	return h.node.GRPCAddr()
}

func dialLoopbackGRPC(t *testing.T, addr string) (*grpc.ClientConn, pbv1.DaemonServiceClient) {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient(%s): %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, pbv1.NewDaemonServiceClient(conn)
}

func httpGetRange(t *testing.T, client *http.Client, url string, start, end int64) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if start >= 0 || end >= 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", max64(start, 0), end))
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body %s: %v", url, err)
	}
	return resp.StatusCode, body, resp.Header
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func sameKeys(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}
