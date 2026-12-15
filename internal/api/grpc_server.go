package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/archive"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/contract"
	"github.com/peerpolis/peerpolis/internal/control"
	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/diag"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/indexer"
	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	"github.com/peerpolis/peerpolis/internal/reach"
	"github.com/peerpolis/peerpolis/internal/search"
	"github.com/peerpolis/peerpolis/internal/session"
	"github.com/peerpolis/peerpolis/internal/source"
	"github.com/peerpolis/peerpolis/internal/storage"
	"github.com/peerpolis/peerpolis/internal/version"
	"github.com/peerpolis/peerpolis/internal/youtubesource"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// reachabilityRunner is the Milestone 16.1 self-test contract used by the
// local API. *reach.Service implements it; tests inject a fake.
type reachabilityRunner interface {
	RunTest(ctx context.Context, req reach.Request) (*ppnet.ReachabilityTestResult, error)
}

// libraryAuditRunner is the Core M30.2 audit surface. The concrete
// *library.Auditor satisfies it; tests can inject a fake.
type libraryAuditRunner interface {
	Trigger(ctx context.Context, opts library.AuditOptions) (library.AuditReport, error)
	LastAuditState() (storage.LibraryAuditState, bool)
}

// GRPCServer exposes the local DaemonService Control API over Unix Domain Socket or loopback TCP.
type GRPCServer struct {
	pbv1.UnimplementedDaemonServiceServer

	host                        *control.Host
	groups                      *control.GroupManager
	repo                        *storage.Repository
	swarm                       *data.SwarmEngine
	watcher                     *indexer.Watcher
	searchIdx                   search.SearchIndex
	ultrapeer                   *search.UltrapeerRouter
	channels                    *control.ChannelManager
	contracts                   *contract.Engine
	identityMgr                 *identity.Manager
	bandwidthGov                *ppnet.BandwidthGovernor
	networkControls             *NetworkControls
	networkIPPreference         func() string
	saveNetworkIPPreference     func(string) error
	storageGC                   *storage.StorageGC
	integrityAuditor            *storage.IntegrityAuditor
	diagCollector               *diag.Collector
	sessionMgr                  *session.Manager
	stremioBridge               *StremioBridge
	mediaServer                 *MediaServer
	globalShares                *GlobalShareReconciler
	storageCfg                  *storage.StorageConfigService
	debridSource                *source.Service
	remoteTokens                *RemoteTokenService
	remoteControl               *RemoteServer
	remotePlayers               *RemotePlayerRegistry
	reachability                reachabilityRunner
	debridSourceConfigPath      string
	library                     *library.Service
	libraryAuditor              libraryAuditRunner
	archive                     *archive.Service
	archiveConfigPath           string
	youtube                     *youtubesource.Service
	youtubeConfigPath           string
	libraryConfigPath           string
	libraryMu                   sync.RWMutex
	libraryPolicy               config.LibraryConfig
	libraryPolicySet            bool
	libraryPolicyPendingRestart bool
	libraryPolicyApplier        func(config.LibraryConfig) error
	protectedPaths              []string
	httpStreamBaseURL           string
	privateBTAddr               string
	startedAt                   time.Time
	server                      *grpc.Server
	listener                    net.Listener
	unixPath                    string
}

// AttachDataPlane wires the Milestone 2 storage repository, SwarmEngine, and mount Watcher
// into the gRPC server.
func (s *GRPCServer) AttachDataPlane(repo *storage.Repository, swarm *data.SwarmEngine, watcher *indexer.Watcher) {
	s.repo = repo
	s.swarm = swarm
	s.watcher = watcher
}

// AttachSearchAndChannels wires the Milestone 3 SearchIndex and ChannelManager into the gRPC server.
func (s *GRPCServer) AttachSearchAndChannels(searchIdx search.SearchIndex, channels *control.ChannelManager) {
	s.searchIdx = searchIdx
	s.channels = channels
}

// AttachUltrapeer wires the Milestone 6A UltrapeerRouter into the gRPC server so Public Group
// bootstrap peers are registered for federated search automatically.
func (s *GRPCServer) AttachUltrapeer(u *search.UltrapeerRouter) {
	s.ultrapeer = u
}

// AttachContractEngine wires the Milestone 4 ContractEngine into the gRPC server.
func (s *GRPCServer) AttachContractEngine(eng *contract.Engine) {
	s.contracts = eng
}

// AttachIdentityManager wires the Milestone 7 multi-device pairing, revocation, and recovery manager.
func (s *GRPCServer) AttachIdentityManager(mgr *identity.Manager) {
	s.identityMgr = mgr
}

// AttachBandwidthGovernor wires the Milestone 8 BandwidthGovernor into GetBandwidthPolicy/SetBandwidthPolicy.
func (s *GRPCServer) AttachBandwidthGovernor(gov *ppnet.BandwidthGovernor) {
	s.bandwidthGov = gov
}

// AttachStorageHygiene wires the Milestone 8 StorageGC and IntegrityAuditor services.
func (s *GRPCServer) AttachStorageHygiene(gc *storage.StorageGC, auditor *storage.IntegrityAuditor) {
	s.storageGC = gc
	s.integrityAuditor = auditor
}

// AttachDiagnostics wires the Milestone 8 diagnostics Collector into GetDiagnostics.
func (s *GRPCServer) AttachDiagnostics(collector *diag.Collector) {
	s.diagCollector = collector
}

// AttachReachability wires the Milestone 16.1 port reachability self-test service.
func (s *GRPCServer) AttachReachability(svc reachabilityRunner) {
	s.reachability = svc
}

// AttachDebridSource wires the Milestone 18 owner-account Debrid source role.
// The optional config path enables the Milestone 18.2 local configuration RPCs.
func (s *GRPCServer) AttachDebridSource(svc *source.Service, configPath ...string) {
	s.debridSource = svc
	if len(configPath) > 0 {
		s.debridSourceConfigPath = strings.TrimSpace(configPath[0])
	}
}

// AttachLibrary wires the Milestone 19 unified content library into the RPC surface.
// The optional running [library] policy is reported by GetLibraryConfig (M19.1).
func (s *GRPCServer) AttachLibrary(svc *library.Service, configPath string, policy ...config.LibraryConfig) {
	s.libraryMu.Lock()
	defer s.libraryMu.Unlock()
	s.library = svc
	s.libraryConfigPath = strings.TrimSpace(configPath)
	if len(policy) > 0 {
		p := policy[0]
		p.Normalize()
		s.libraryPolicy = p
		s.libraryPolicySet = true
		s.libraryPolicyPendingRestart = false
	}
}

// AttachLibraryAuditor wires the Core M30.2 bounded library/staging auditor.
func (s *GRPCServer) AttachLibraryAuditor(auditor libraryAuditRunner) {
	s.libraryAuditor = auditor
}

// SetLibraryPolicyApplier installs a live policy-reconfiguration callback used by
// SetLibraryConfig when updating [library] auto-promotion settings.
func (s *GRPCServer) SetLibraryPolicyApplier(fn func(config.LibraryConfig) error) {
	s.libraryMu.Lock()
	defer s.libraryMu.Unlock()
	s.libraryPolicyApplier = fn
}

// AttachArchive wires the Milestone 20 external HTTP/archive provider into the RPC surface.
func (s *GRPCServer) AttachArchive(svc *archive.Service, configPath string) {
	s.archive = svc
	s.archiveConfigPath = strings.TrimSpace(configPath)
}

// AttachYouTube wires the Milestone 20.3 YouTube Music source engine into the RPC surface.
func (s *GRPCServer) AttachYouTube(svc *youtubesource.Service, configPath string) {
	s.youtube = svc
	s.youtubeConfigPath = strings.TrimSpace(configPath)
}

// AttachSessionManager wires the Milestone 9 ephemeral Listening Party Manager into the gRPC server.
func (s *GRPCServer) AttachSessionManager(mgr *session.Manager) {
	s.sessionMgr = mgr
}

// AttachMediaServer wires the Core M34 opt-in media server into
// GetMediaServerInfo and the media-server telemetry provider.
func (s *GRPCServer) AttachMediaServer(server *MediaServer) {
	s.mediaServer = server
}

// AttachStremioBridge wires the Milestone 9 opt-in StremioBridge into GetStremioBridgeInfo.
func (s *GRPCServer) AttachStremioBridge(bridge *StremioBridge) {
	s.stremioBridge = bridge
}

// AttachGlobalShares wires the Milestone 12 global-share reconciler into the RPC surface.
func (s *GRPCServer) AttachGlobalShares(reconciler *GlobalShareReconciler) {
	s.globalShares = reconciler
}

// AttachStorageConfig wires the Milestone 12 storage-path inspection/update service.
func (s *GRPCServer) AttachStorageConfig(svc *storage.StorageConfigService) {
	s.storageCfg = svc
}

// SetProtectedPaths records the daemon-owned directories that may never be shared.
func (s *GRPCServer) SetProtectedPaths(paths []string) {
	s.protectedPaths = append([]string(nil), paths...)
}

// SetHTTPStreamBaseURL configures the local HTTP streaming base URL (e.g. http://127.0.0.1:17420)
// returned in GetNodeStatus, Search hits, and WatchEvents notifications.
func (s *GRPCServer) SetHTTPStreamBaseURL(baseURL string) {
	s.httpStreamBaseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
}

// SetPrivateBTAddr records the local direct private BitTorrent listener address for GetNodeStatus.
func (s *GRPCServer) SetPrivateBTAddr(addr string) {
	s.privateBTAddr = strings.TrimSpace(addr)
}

// NewGRPCServer binds a local gRPC listener (unix:///path/to/sock with 0600 permissions & stale-socket
// recovery, or loopback TCP 127.0.0.1:<port>) and registers all DaemonService handlers.
func NewGRPCServer(addr string, host *control.Host, groups *control.GroupManager) (*GRPCServer, error) {
	if host == nil || groups == nil {
		return nil, errors.New("new grpc server: host and group manager are required")
	}
	if addr == "" {
		return nil, errors.New("new grpc server: empty listen address")
	}

	var (
		lis      net.Listener
		unixPath string
		err      error
	)
	if strings.HasPrefix(addr, "unix://") {
		unixPath = strings.TrimPrefix(addr, "unix://")
		if unixPath == "" {
			return nil, errors.New("new grpc server: empty unix socket path")
		}
		if mkErr := os.MkdirAll(filepath.Dir(unixPath), 0o700); mkErr != nil {
			return nil, fmt.Errorf("create unix socket parent dir %q: %w", filepath.Dir(unixPath), mkErr)
		}
		if _, statErr := os.Stat(unixPath); statErr == nil {
			// Probe whether an existing peerpolisd process is actively serving this socket.
			probeConn, dialErr := net.DialTimeout("unix", unixPath, 200*time.Millisecond)
			if dialErr == nil {
				_ = probeConn.Close()
				return nil, fmt.Errorf("unix socket %q is already active", unixPath)
			}
			// Stale socket left over from an ungraceful exit: clean it up safely.
			if rmErr := os.Remove(unixPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return nil, fmt.Errorf("remove stale unix socket %q: %w", unixPath, rmErr)
			}
		}
		lis, err = net.Listen("unix", unixPath)
		if err == nil {
			if chmodErr := restrictUnixSocketPerms(unixPath); chmodErr != nil {
				_ = lis.Close()
				_ = os.Remove(unixPath)
				return nil, fmt.Errorf("chmod unix socket %q: %w", unixPath, chmodErr)
			}
		}
	} else {
		lis, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("listen grpc %q: %w", addr, err)
	}

	s := &GRPCServer{
		host:      host,
		groups:    groups,
		startedAt: time.Now().UTC(),
		server: grpc.NewServer(
			grpc.MaxRecvMsgSize(16<<20),
			grpc.MaxSendMsgSize(16<<20),
		),
		listener: lis,
		unixPath: unixPath,
	}
	pbv1.RegisterDaemonServiceServer(s.server, s)
	return s, nil
}

// Addr returns the bound listener address (useful with ephemeral port 127.0.0.1:0).
func (s *GRPCServer) Addr() string {
	return s.listener.Addr().String()
}

// ListenURI returns the canonical client dial URI (unix:///path or host:port).
func (s *GRPCServer) ListenURI() string {
	if s.unixPath != "" {
		return "unix://" + s.unixPath
	}
	return s.Addr()
}

// Serve serves gRPC requests until ctx is canceled, then performs a graceful stop.
func (s *GRPCServer) Serve(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		s.Stop()
		return nil
	case err := <-errCh:
		return err
	}
}

// Stop gracefully stops the gRPC server (with a bounded timeout fallback to hard Stop).
func (s *GRPCServer) Stop() {
	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		s.server.Stop()
	}
	if s.unixPath != "" {
		_ = os.Remove(s.unixPath)
	}
}

func (s *GRPCServer) Ping(_ context.Context, _ *pbv1.PingRequest) (*pbv1.PingResponse, error) {
	return &pbv1.PingResponse{
		Version:       version.Short(),
		UptimeSeconds: int64(time.Since(s.startedAt).Seconds()),
	}, nil
}

func (s *GRPCServer) GetIdentity(_ context.Context, _ *pbv1.GetIdentityRequest) (*pbv1.GetIdentityResponse, error) {
	id := s.host.Identity()
	return &pbv1.GetIdentityResponse{
		UserId:            id.UserID(),
		NodePeerId:        s.host.PeerID().String(),
		DeviceCertificate: id.DeviceCertificate(),
		ListenAddrs:       s.host.FullAddrs(),
	}, nil
}

func (s *GRPCServer) CreateGroup(ctx context.Context, req *pbv1.CreateGroupRequest) (*pbv1.CreateGroupResponse, error) {
	tier := req.GetTier()
	if tier == pbv1.GroupTier_GROUP_TIER_UNSPECIFIED {
		tier = pbv1.GroupTier_GROUP_TIER_PRIVATE
	}
	summary, err := s.groups.CreateGroupWithPolicy(
		ctx,
		req.GetName(),
		tier,
		req.GetLocalPoolCapBytes(),
		req.GetAllowPublicSwarmBridge(),
		req.GetDefaultSwarmVisibility(),
	)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create group: %v", err)
	}
	return &pbv1.CreateGroupResponse{Group: summary}, nil
}

func (s *GRPCServer) CreateInvite(ctx context.Context, req *pbv1.CreateInviteRequest) (*pbv1.CreateInviteResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	var ttl time.Duration
	if req.GetTtlSeconds() > 0 {
		ttl = time.Duration(req.GetTtlSeconds()) * time.Second
	}
	token, expiresAt, err := s.groups.CreateInvite(ctx, req.GetGroupId(), ttl)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create invite: %v", err)
	}
	return &pbv1.CreateInviteResponse{
		InviteToken: token,
		ExpiresAt:   expiresAt,
	}, nil
}

func (s *GRPCServer) JoinGroup(ctx context.Context, req *pbv1.JoinGroupRequest) (*pbv1.JoinGroupResponse, error) {
	if req.GetPublicGroup() {
		summary, err := s.groups.EnsurePublicGroup(ctx, "", 0, req.GetBootstrapAddrs())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "join public group: %v", err)
		}
		if s.ultrapeer != nil {
			for _, addrStr := range req.GetBootstrapAddrs() {
				if trimmed := strings.TrimSpace(addrStr); trimmed != "" {
					_, _ = s.ultrapeer.ConnectAndAddUltrapeer(ctx, trimmed)
				}
			}
		}
		return &pbv1.JoinGroupResponse{Group: summary}, nil
	}
	if req.GetInviteToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "invite_token is required (or set public_group=true)")
	}
	summary, err := s.groups.JoinGroupWithInvite(ctx, []byte(req.GetInviteToken()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "join group: %v", err)
	}
	return &pbv1.JoinGroupResponse{Group: summary}, nil
}

func (s *GRPCServer) ListGroups(ctx context.Context, _ *pbv1.ListGroupsRequest) (*pbv1.ListGroupsResponse, error) {
	groups, err := s.groups.ListGroups(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list groups: %v", err)
	}
	return &pbv1.ListGroupsResponse{Groups: groups}, nil
}

func (s *GRPCServer) ListGroupEvents(ctx context.Context, req *pbv1.ListGroupEventsRequest) (*pbv1.ListGroupEventsResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	records, err := s.groups.ListEvents(ctx, req.GetGroupId(), req.GetHeadsOnly(), int(req.GetLimit()))
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "list group events: %v", err)
	}
	out := make([]*pbv1.GroupEventRecord, 0, len(records))
	for _, rec := range records {
		out = append(out, &pbv1.GroupEventRecord{
			Event:        rec.Event,
			AuthorUserId: rec.AuthorUserID,
			IsHead:       rec.IsHead,
		})
	}
	return &pbv1.ListGroupEventsResponse{Events: out}, nil
}

func (s *GRPCServer) PublishGroupEvent(ctx context.Context, req *pbv1.PublishGroupEventRequest) (*pbv1.PublishGroupEventResponse, error) {
	if req.GetGroupId() == "" || req.GetEventType() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and event_type are required")
	}
	ev, err := s.groups.PublishEvent(ctx, req.GetGroupId(), req.GetEventType(), req.GetPayload())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "publish group event: %v", err)
	}
	return &pbv1.PublishGroupEventResponse{Event: ev}, nil
}

func (s *GRPCServer) AddShare(ctx context.Context, req *pbv1.AddShareRequest) (*pbv1.AddShareResponse, error) {
	if s.swarm == nil || s.repo == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if req.GetGroupId() == "" || req.GetLocalPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and local_path are required")
	}

	absPath, err := normalizeLocalMountPath(req.GetLocalPath())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "resolve local_path: %v", err)
	}

	excludes, err := s.repo.ListChildMountsOtherGroups(ctx, absPath, req.GetGroupId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "resolve excluded child mounts: %v", err)
	}

	if err := storage.ValidateProtectedPath(absPath, s.protectedPaths); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "add share: %v", err)
	}

	manifest, err := s.swarm.IndexAndSeed(ctx, data.IndexRequest{
		GroupID:              req.GetGroupId(),
		LocalPath:            absPath,
		Title:                req.GetTitle(),
		SwarmVisibility:      req.GetSwarmVisibility(),
		GenerateHybrid:       req.GetGenerateHybrid(),
		PublicTrackers:       req.GetPublicTrackers(),
		RequestProactiveSeed: req.GetRequestProactiveSeed(),
		ExcludeSubpaths:      excludes,
	})
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "add share: %v", err)
	}

	mountRec := storage.ShareMountRecord{
		MountID:              deriveMountID(req.GetGroupId(), absPath),
		LocalPath:            absPath,
		GroupID:              req.GetGroupId(),
		RequestProactiveSeed: req.GetRequestProactiveSeed(),
		SwarmVisibility:      manifest.SwarmVisibility,
		InfoHashV2:           manifest.InfoHashV2,
		InfoHashV1:           manifest.InfoHashV1,
		LastIndexedAt:        manifest.CreatedAt,
	}
	staleManifestID := ""
	if s.globalShares != nil {
		stale, cerr := s.globalShares.ClaimPathForExplicit(ctx, mountRec)
		if cerr != nil {
			return nil, status.Errorf(codes.Internal, "claim share mount: %v", cerr)
		}
		staleManifestID = stale
	} else if err := s.repo.UpsertShareMount(ctx, mountRec); err != nil {
		return nil, status.Errorf(codes.Internal, "persist share mount: %v", err)
	}

	ev, err := s.groups.PublishManifest(ctx, req.GetGroupId(), manifest)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "publish manifest: %v", err)
	}

	if s.watcher != nil {
		_ = s.watcher.AddMount(indexer.WatchTarget{
			GroupID:         req.GetGroupId(),
			LocalPath:       absPath,
			ExcludeSubpaths: excludes,
		})
	}
	if staleManifestID != "" && s.globalShares != nil && staleManifestID != manifest.ManifestId {
		_ = s.globalShares.RevokeStaleManifest(ctx, req.GetGroupId(), staleManifestID)
	}

	// Enforce subdirectory permission boundary: if an ancestor directory is mounted to another group,
	// re-index that ancestor mount so this narrower mount's files are excluded from the parent group.
	if ancestors, aerr := s.repo.ListAncestorMountsOtherGroups(ctx, absPath, req.GetGroupId()); aerr == nil {
		for _, anc := range ancestors {
			if anc.GlobalShareID != "" {
				if s.globalShares != nil {
					s.globalShares.EnqueueGroup(anc.GroupID)
				}
				continue
			}
			ancExcludes, eerr := s.repo.ListChildMountsOtherGroups(ctx, anc.LocalPath, anc.GroupID)
			if eerr != nil {
				continue
			}
			ancManifest, ierr := s.swarm.IndexAndSeed(ctx, data.IndexRequest{
				GroupID:              anc.GroupID,
				LocalPath:            anc.LocalPath,
				SwarmVisibility:      anc.SwarmVisibility,
				GenerateHybrid:       len(anc.InfoHashV1) == 20,
				RequestProactiveSeed: anc.RequestProactiveSeed,
				ExcludeSubpaths:      ancExcludes,
			})
			if ierr != nil {
				continue
			}
			anc.InfoHashV2 = ancManifest.InfoHashV2
			anc.InfoHashV1 = ancManifest.InfoHashV1
			anc.LastIndexedAt = ancManifest.CreatedAt
			_ = s.repo.UpsertShareMount(ctx, anc)
			_, _ = s.groups.PublishManifest(ctx, anc.GroupID, ancManifest)
			if s.watcher != nil {
				_ = s.watcher.AddMount(indexer.WatchTarget{
					GroupID:         anc.GroupID,
					LocalPath:       anc.LocalPath,
					ExcludeSubpaths: ancExcludes,
				})
			}
		}
	}

	return &pbv1.AddShareResponse{
		Mount:    shareMountToProto(mountRec),
		Manifest: manifest,
		Event:    ev,
	}, nil
}

func (s *GRPCServer) ListShares(ctx context.Context, req *pbv1.ListSharesRequest) (*pbv1.ListSharesResponse, error) {
	if s.repo == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage repository is not initialized")
	}
	mounts, err := s.repo.ListShareMounts(ctx, req.GetGroupId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list share mounts: %v", err)
	}
	manifests, err := s.repo.ListCatalogManifests(ctx, req.GetGroupId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list catalog manifests: %v", err)
	}

	resp := &pbv1.ListSharesResponse{
		Mounts:    make([]*pbv1.ShareMountInfo, 0, len(mounts)),
		Manifests: make([]*pbv1.CatalogManifestSummary, 0, len(manifests)),
	}
	for _, m := range mounts {
		resp.Mounts = append(resp.Mounts, shareMountToProto(m))
	}
	for _, cm := range manifests {
		resp.Manifests = append(resp.Manifests, &pbv1.CatalogManifestSummary{
			ManifestId:      cm.ManifestID,
			GroupId:         cm.GroupID,
			OwnerUserId:     cm.OwnerUserID,
			InfoHashV2Hex:   hex.EncodeToString(cm.InfoHashV2),
			InfoHashV1Hex:   hex.EncodeToString(cm.InfoHashV1),
			SwarmVisibility: cm.SwarmVisibility,
			FileCount:       uint32(cm.FileCount),
			TotalSizeBytes:  cm.TotalSizeBytes,
			CreatedAt:       cm.CreatedAt,
		})
	}
	return resp, nil
}

func (s *GRPCServer) DownloadContent(ctx context.Context, req *pbv1.DownloadContentRequest) (*pbv1.DownloadContentResponse, error) {
	if s.swarm == nil || s.repo == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if req.GetGroupId() == "" || req.GetInfoHashV2Hex() == "" || req.GetDestDir() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id, info_hash_v2_hex, and dest_dir are required")
	}

	infoHashV2, err := hex.DecodeString(strings.TrimSpace(req.GetInfoHashV2Hex()))
	if err != nil || len(infoHashV2) != sha256.Size {
		return nil, status.Error(codes.InvalidArgument, "info_hash_v2_hex must be a 64-character hex SHA-256 hash")
	}

	manifest, err := s.repo.GetManifestByInfoHash(ctx, req.GetGroupId(), infoHashV2)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "manifest %s not found in group %s", req.GetInfoHashV2Hex(), req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "lookup manifest: %v", err)
	}

	handle, err := s.swarm.EnsureSwarm(ctx, req.GetGroupId(), manifest, req.GetDestDir())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "ensure swarm: %v", err)
	}
	if req.GetWait() {
		if err := handle.WaitComplete(ctx); err != nil {
			return nil, status.Errorf(codes.DeadlineExceeded, "download wait failed: %v", err)
		}
	}
	return &pbv1.DownloadContentResponse{
		Status: swarmStatsToProto(handle.Stats()),
	}, nil
}

func (s *GRPCServer) GetSwarmStatus(ctx context.Context, req *pbv1.GetSwarmStatusRequest) (*pbv1.GetSwarmStatusResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if req.GetGroupId() == "" || req.GetInfoHashV2Hex() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and info_hash_v2_hex are required")
	}
	infoHashV2, err := hex.DecodeString(strings.TrimSpace(req.GetInfoHashV2Hex()))
	if err != nil || len(infoHashV2) != sha256.Size {
		return nil, status.Error(codes.InvalidArgument, "info_hash_v2_hex must be a 64-character hex SHA-256 hash")
	}
	st, err := s.swarm.SwarmHealth(ctx, req.GetGroupId(), infoHashV2)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "swarm status: %v", err)
	}
	return &pbv1.GetSwarmStatusResponse{
		Status: swarmStatsToProto(st),
	}, nil
}

// InspectExternalTorrent resolves BEP 9 metainfo exclusively through SwarmEngine's publicClient
// without downloading payload pieces or touching privateClient / private group catalogs.
func (s *GRPCServer) InspectExternalTorrent(ctx context.Context, req *pbv1.InspectExternalTorrentRequest) (*pbv1.InspectExternalTorrentResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}

	res, err := s.swarm.InspectExternalTorrent(ctx, data.ExternalTorrentRequest{
		MagnetURI: req.GetMagnetUri(),
		InfoHash:  req.GetInfoHash(),
		Trackers:  req.GetTrackers(),
		Timeout:   time.Duration(req.GetTimeoutMs()) * time.Millisecond,
		Metainfo:  req.GetMetainfo(),
		AudioOnly: req.GetAudioOnly(),
	})
	if err != nil {
		return nil, mapExternalSwarmGRPCError("inspect external torrent", err)
	}

	files := make([]*pbv1.ExternalTorrentFile, 0, len(res.Files))
	for _, f := range res.Files {
		files = append(files, &pbv1.ExternalTorrentFile{
			FileIndex: int32(f.FileIndex),
			Path:      f.Path,
			SizeBytes: f.SizeBytes,
		})
	}
	return &pbv1.InspectExternalTorrentResponse{
		InfoHash:       res.InfoHash,
		TorrentName:    res.TorrentName,
		Files:          files,
		Trackers:       append([]string(nil), res.Trackers...),
		TotalFileCount: uint32(max(res.TotalFileCount, 0)),
		AudioFileCount: uint32(max(res.AudioFileCount, 0)),
	}, nil
}

// OpenExternalPublicStream joins an external torrent exclusively on SwarmEngine's publicClient
// (NoUpload: false permanently enforced), configures Head/Tail + sequential read-ahead into
// storage/stream_cache/, and returns a loopback HTTP Range streaming URL.
func (s *GRPCServer) OpenExternalPublicStream(ctx context.Context, req *pbv1.OpenExternalPublicStreamRequest) (*pbv1.OpenExternalPublicStreamResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if s.httpStreamBaseURL == "" {
		return nil, status.Error(codes.FailedPrecondition, "http streaming server is not configured")
	}

	rawAllowed := req.GetAllowedFileIndices()
	var allowed []int
	if len(rawAllowed) > 0 {
		allowed = make([]int, len(rawAllowed))
		for i, idx := range rawAllowed {
			allowed[i] = int(idx)
		}
	}

	res, err := s.swarm.OpenExternalPublicStream(ctx, data.ExternalTorrentRequest{
		MagnetURI:          req.GetMagnetUri(),
		InfoHash:           req.GetInfoHash(),
		Trackers:           req.GetTrackers(),
		AllowedFileIndices: allowed,
		Provenance:         libraryProvenanceHintFromProto(req.GetProvenance()),
	}, int(req.GetFileIndex()))
	if err != nil {
		return nil, mapExternalSwarmGRPCError("open external public stream", err)
	}

	return &pbv1.OpenExternalPublicStreamResponse{
		InfoHash:          res.InfoHash,
		FileIndex:         int32(res.FileIndex),
		FilePath:          res.FilePath,
		SizeBytes:         res.SizeBytes,
		MimeType:          res.MimeType,
		StreamUrl:         BuildExternalStreamURL(s.httpStreamBaseURL, res.InfoHash, res.FileIndex),
		ServedFromLibrary: res.ServedFromLibrary,
		LibraryContentId:  res.LibraryContentID,
		LibraryPath:       res.LibraryPath,
		SwarmStats: &pbv1.SwarmStats{
			Seeders:  res.Stats.Seeders,
			Leechers: res.Stats.Leechers,
			Peers:    res.Stats.Peers,
		},
	}, nil
}

func mapExternalSwarmGRPCError(op string, err error) error {
	switch {
	case errors.Is(err, data.ErrInvalidExternalTorrent), errors.Is(err, data.ErrInvalidFileIndex):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, data.ErrExternalInspectTimeout), errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	case errors.Is(err, context.Canceled):
		return status.Errorf(codes.Canceled, "%s: %v", op, err)
	case errors.Is(err, data.ErrExternalStreamNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, data.ErrExternalStreamClosing):
		return status.Errorf(codes.Aborted, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

func (s *GRPCServer) Search(ctx context.Context, req *pbv1.SearchRequest) (*pbv1.SearchResponse, error) {
	if s.searchIdx == nil {
		return nil, status.Error(codes.FailedPrecondition, "search index is not initialized")
	}
	if strings.TrimSpace(req.GetQuery()) == "" {
		return nil, status.Error(codes.InvalidArgument, "query is required")
	}

	hits, err := s.searchIdx.Query(ctx, search.SearchRequest{
		Query:          req.GetQuery(),
		GroupIDs:       req.GetGroupIds(),
		MimeTypePrefix: req.GetMimeTypePrefix(),
		Limit:          int(req.GetLimit()),
		Offset:         int(req.GetOffset()),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "search: %v", err)
	}

	out := make([]*pbv1.SearchHit, 0, len(hits))
	for _, h := range hits {
		piecesRootHex := hex.EncodeToString(h.PiecesRoot)
		out = append(out, &pbv1.SearchHit{
			GroupId:         h.GroupID,
			GroupName:       h.GroupName,
			ManifestId:      h.ManifestID,
			OwnerUserId:     h.OwnerUserID,
			InfoHashV2Hex:   hex.EncodeToString(h.InfoHashV2),
			InfoHashV1Hex:   hex.EncodeToString(h.InfoHashV1),
			SwarmVisibility: h.SwarmVisibility,
			PiecesRootHex:   piecesRootHex,
			RelativePath:    h.RelativePath,
			FileName:        h.FileName,
			SizeBytes:       h.SizeBytes,
			MimeType:        h.MimeType,
			Tags:            h.Tags,
			CreatedAt:       h.CreatedAt,
			Rank:            h.Rank,
			StreamUrl:       BuildStreamURL(s.httpStreamBaseURL, h.GroupID, piecesRootHex),
			Remote:          h.Remote,
			SourcePeerId:    h.SourcePeerID,
			Codec:           strings.TrimSpace(h.Tags["codec"]),
			BitrateKbps:     parseUint32Tag(h.Tags, "bitrate_kbps"),
			SampleRateHz:    parseUint32Tag(h.Tags, "sample_rate_hz"),
			BitDepth:        parseUint32Tag(h.Tags, "bit_depth"),
			Channels:        parseUint32Tag(h.Tags, "channels"),
		})
	}
	return &pbv1.SearchResponse{Hits: out}, nil
}

func parseUint32Tag(tags map[string]string, key string) uint32 {
	if len(tags) == 0 {
		return 0
	}
	raw := strings.TrimSpace(tags[key])
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(v)
}

func (s *GRPCServer) CreateChannel(ctx context.Context, req *pbv1.CreateChannelRequest) (*pbv1.CreateChannelResponse, error) {
	if s.channels == nil {
		return nil, status.Error(codes.FailedPrecondition, "channel service is not initialized")
	}
	if strings.TrimSpace(req.GetName()) == "" || len(req.GetBoundGroupIds()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "name and at least one bound_group_id are required")
	}

	ch, err := s.channels.CreateChannelWithDescription(
		ctx,
		req.GetName(),
		req.GetDescription(),
		req.GetBoundGroupIds(),
		req.GetMaintainerPubKeys(),
	)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create channel: %v", err)
	}

	rec, err := s.channels.GetChannel(ctx, ch.ChannelId)
	if err != nil {
		return &pbv1.CreateChannelResponse{
			Channel: &pbv1.ChannelInfo{Channel: ch},
		}, nil
	}
	return &pbv1.CreateChannelResponse{
		Channel: channelRecordToProto(*rec),
	}, nil
}

func (s *GRPCServer) ListChannels(ctx context.Context, req *pbv1.ListChannelsRequest) (*pbv1.ListChannelsResponse, error) {
	if s.channels == nil {
		return nil, status.Error(codes.FailedPrecondition, "channel service is not initialized")
	}
	records, err := s.channels.ListChannels(ctx, req.GetGroupId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list channels: %v", err)
	}
	out := make([]*pbv1.ChannelInfo, 0, len(records))
	for _, rec := range records {
		out = append(out, channelRecordToProto(rec))
	}
	return &pbv1.ListChannelsResponse{Channels: out}, nil
}

func (s *GRPCServer) PublishChannelRelease(ctx context.Context, req *pbv1.PublishChannelReleaseRequest) (*pbv1.PublishChannelReleaseResponse, error) {
	if s.channels == nil {
		return nil, status.Error(codes.FailedPrecondition, "channel service is not initialized")
	}
	if req.GetChannelId() == "" || req.GetLocalPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "channel_id and local_path are required")
	}
	rel, err := s.channels.PublishRelease(
		ctx,
		req.GetChannelId(),
		req.GetLocalPath(),
		req.GetReleaseNotes(),
		req.GetRequestProactiveSeed(),
		req.GetSwarmVisibility(),
	)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "publish channel release: %v", err)
	}
	return &pbv1.PublishChannelReleaseResponse{Release: rel}, nil
}

func (s *GRPCServer) ListChannelReleases(ctx context.Context, req *pbv1.ListChannelReleasesRequest) (*pbv1.ListChannelReleasesResponse, error) {
	if s.channels == nil {
		return nil, status.Error(codes.FailedPrecondition, "channel service is not initialized")
	}
	if req.GetChannelId() == "" {
		return nil, status.Error(codes.InvalidArgument, "channel_id is required")
	}
	records, err := s.channels.ListChannelReleases(ctx, req.GetChannelId(), int(req.GetLimit()))
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "channel %s not found", req.GetChannelId())
		}
		return nil, status.Errorf(codes.Internal, "list channel releases: %v", err)
	}
	out := make([]*pbv1.ChannelReleaseInfo, 0, len(records))
	for _, rec := range records {
		out = append(out, &pbv1.ChannelReleaseInfo{
			Release:   rec.Release,
			GroupId:   rec.GroupID,
			ExpiresAt: rec.ExpiresAt,
		})
	}
	return &pbv1.ListChannelReleasesResponse{Releases: out}, nil
}

func (s *GRPCServer) SetChannelSubscription(ctx context.Context, req *pbv1.SetChannelSubscriptionRequest) (*pbv1.SetChannelSubscriptionResponse, error) {
	if s.channels == nil {
		return nil, status.Error(codes.FailedPrecondition, "channel service is not initialized")
	}
	if req.GetChannelId() == "" {
		return nil, status.Error(codes.InvalidArgument, "channel_id is required")
	}
	if err := s.channels.SetSubscription(ctx, req.GetChannelId(), req.GetSubscribed(), req.GetAutoSeed()); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "channel %s not found", req.GetChannelId())
		}
		return nil, status.Errorf(codes.InvalidArgument, "set channel subscription: %v", err)
	}
	rec, err := s.channels.GetChannel(ctx, req.GetChannelId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "reload channel: %v", err)
	}
	return &pbv1.SetChannelSubscriptionResponse{
		Channel: channelRecordToProto(*rec),
	}, nil
}

func (s *GRPCServer) SetGroupPoolCap(ctx context.Context, req *pbv1.SetGroupPoolCapRequest) (*pbv1.SetGroupPoolCapResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	summary, err := s.groups.SetGroupPoolCap(ctx, req.GetGroupId(), req.GetLocalPoolCapBytes())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.InvalidArgument, "set group pool cap: %v", err)
	}
	var reclaimed uint64
	if s.contracts != nil {
		reclaimed, err = s.contracts.EnforcePoolQuotas(ctx, req.GetGroupId())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "enforce pool quotas: %v", err)
		}
	}
	return &pbv1.SetGroupPoolCapResponse{
		Group:          summary,
		ReclaimedBytes: reclaimed,
	}, nil
}

func (s *GRPCServer) GetContractStatus(ctx context.Context, req *pbv1.GetContractStatusRequest) (*pbv1.GetContractStatusResponse, error) {
	if s.contracts == nil {
		return nil, status.Error(codes.FailedPrecondition, "contract engine is not initialized")
	}
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	snap, err := s.contracts.GetContractStatus(ctx, req.GetGroupId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "get contract status: %v", err)
	}

	acct := make([]*pbv1.PeerAccountingInfo, 0, len(snap.Standings))
	for _, st := range snap.Standings {
		ratio := st.EffectiveRatio
		if math.IsInf(ratio, 0) || math.IsNaN(ratio) {
			ratio = -1 // Sentinel for infinite/unbounded ratio (0 bytes downloaded)
		}
		acct = append(acct, &pbv1.PeerAccountingInfo{
			GroupId:         st.GroupID,
			UserId:          st.UserID,
			BytesUploaded:   st.BytesUploaded,
			BytesDownloaded: st.BytesDownloaded,
			GbHoursSeeded:   st.GBHoursSeeded,
			MissedAudits:    st.MissedAudits,
			CreditRevoked:   st.CreditRevoked,
			EffectiveRatio:  ratio,
			DownloadAllowed: st.DownloadAllowed,
			UpdatedAt:       st.UpdatedAt,
		})
	}

	return &pbv1.GetContractStatusResponse{
		GroupId:           snap.GroupID,
		Contract:          snap.Contract,
		LocalPoolCapBytes: snap.LocalPoolCapBytes,
		PoolUsedBytes:     snap.PoolUsedBytes,
		LeaseCount:        snap.LeaseCount,
		PeerAccounting:    acct,
	}, nil
}

func (s *GRPCServer) ListPoolLeases(ctx context.Context, req *pbv1.ListPoolLeasesRequest) (*pbv1.ListPoolLeasesResponse, error) {
	if s.repo == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage repository is not initialized")
	}
	leaseType := int(req.GetLeaseType())
	leases, err := s.repo.ListStorageLeases(ctx, req.GetGroupId(), leaseType)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list pool leases: %v", err)
	}

	out := make([]*pbv1.StorageLeaseInfo, 0, len(leases))
	var total uint64
	for _, l := range leases {
		total += l.SizeBytes
		out = append(out, &pbv1.StorageLeaseInfo{
			LeaseId:       l.LeaseID,
			GroupId:       l.GroupID,
			InfoHashV2Hex: hex.EncodeToString(l.InfoHashV2),
			PiecesRootHex: hex.EncodeToString(l.PiecesRoot),
			LeaseType:     uint32(l.LeaseType),
			SizeBytes:     l.SizeBytes,
			LocalDiskPath: l.LocalDiskPath,
			CreatedAt:     l.CreatedAt,
			ExpiresAt:     l.ExpiresAt,
			LastServedAt:  l.LastServedAt,
			ChannelId:     l.ChannelID,
			ServeCount:    l.ServeCount,
		})
	}
	return &pbv1.ListPoolLeasesResponse{
		Leases:         out,
		TotalPoolBytes: total,
	}, nil
}

func (s *GRPCServer) TriggerPoolAudit(ctx context.Context, req *pbv1.TriggerPoolAuditRequest) (*pbv1.TriggerPoolAuditResponse, error) {
	if s.contracts == nil {
		return nil, status.Error(codes.FailedPrecondition, "contract engine is not initialized")
	}
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	stats, err := s.contracts.RunAuditCycleWithStats(ctx, req.GetGroupId(), true)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "trigger pool audit: %v", err)
	}
	return &pbv1.TriggerPoolAuditResponse{
		GroupId:          stats.GroupID,
		ChallengesSent:   stats.ChallengesSent,
		ChallengesPassed: stats.ChallengesPassed,
		ChallengesFailed: stats.ChallengesFailed,
		CreditsRevoked:   stats.CreditsRevoked,
		LeasesFlagged:    stats.LeasesFlagged,
	}, nil
}

// Milestone 5: Consolidated Local gRPC API & Live Event Streaming handlers

func (s *GRPCServer) GetNodeStatus(ctx context.Context, _ *pbv1.GetNodeStatusRequest) (*pbv1.GetNodeStatusResponse, error) {
	id := s.host.Identity()
	groups, err := s.groups.ListGroups(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get node status: list groups: %v", err)
	}

	var (
		pubBTAddr      string
		privSwarmCount uint32
		pubSwarmCount  uint32
	)
	if s.swarm != nil {
		pubBTAddr = s.swarm.PublicListenAddr()
		privSwarmCount = uint32(s.swarm.PrivateTorrentCount())
		pubSwarmCount = uint32(s.swarm.PublicTorrentCount())
	}

	return &pbv1.GetNodeStatusResponse{
		Version:             version.Short(),
		UptimeSeconds:       int64(time.Since(s.startedAt).Seconds()),
		UserId:              id.UserID(),
		NodePeerId:          s.host.PeerID().String(),
		DeviceName:          id.DeviceCertificate().GetDeviceName(),
		ListenAddrs:         s.host.FullAddrs(),
		GrpcAddr:            s.ListenURI(),
		HttpStreamBaseUrl:   s.httpStreamBaseURL,
		PrivateBtAddr:       s.privateBTAddr,
		PublicBtAddr:        pubBTAddr,
		GroupCount:          uint32(len(groups)),
		ActivePrivateSwarms: privSwarmCount,
		ActivePublicSwarms:  pubSwarmCount,
		// G6 (M14 Option B): this daemon applies request-supplied trackers only to
		// newly created external public swarms, never to existing public/hybrid
		// swarms such as group shares.
		TrackerGroupMergeGuard: true,
	}, nil
}

func (s *GRPCServer) GetGroup(ctx context.Context, req *pbv1.GetGroupRequest) (*pbv1.GetGroupResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	summary, activeContract, err := s.groups.GetGroup(ctx, req.GetGroupId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "get group: %v", err)
	}
	return &pbv1.GetGroupResponse{
		Group:    summary,
		Contract: activeContract,
	}, nil
}

func (s *GRPCServer) ListGroupMembers(ctx context.Context, req *pbv1.ListGroupMembersRequest) (*pbv1.ListGroupMembersResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	members, err := s.groups.ListGroupMembers(ctx, req.GetGroupId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "list group members: %v", err)
	}
	out := make([]*pbv1.GroupMemberInfo, 0, len(members))
	for _, m := range members {
		out = append(out, &pbv1.GroupMemberInfo{
			UserId:           m.UserID,
			UserPubKey:       m.UserPubKey,
			DisplayName:      m.DisplayName,
			Role:             m.Role,
			ContractAccepted: m.ContractAccepted,
			JoinedAt:         m.JoinedAt,
			Online:           m.Online,
		})
	}
	return &pbv1.ListGroupMembersResponse{Members: out}, nil
}

func (s *GRPCServer) RotateGroupKey(ctx context.Context, req *pbv1.RotateGroupKeyRequest) (*pbv1.RotateGroupKeyResponse, error) {
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	newEpoch, sealed, err := s.groups.RotateGroupKey(ctx, req.GetGroupId(), req.GetRevokedUserId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.InvalidArgument, "rotate group key: %v", err)
	}
	return &pbv1.RotateGroupKeyResponse{
		GroupId:          req.GetGroupId(),
		NewKeyEpoch:      newEpoch,
		RecipientsSealed: uint32(sealed),
	}, nil
}

func (s *GRPCServer) UpdateGroupPoolCap(ctx context.Context, req *pbv1.SetGroupPoolCapRequest) (*pbv1.SetGroupPoolCapResponse, error) {
	return s.SetGroupPoolCap(ctx, req)
}

func (s *GRPCServer) AddShareMount(ctx context.Context, req *pbv1.AddShareRequest) (*pbv1.AddShareResponse, error) {
	return s.AddShare(ctx, req)
}

func (s *GRPCServer) ListShareMounts(ctx context.Context, req *pbv1.ListSharesRequest) (*pbv1.ListSharesResponse, error) {
	return s.ListShares(ctx, req)
}

func (s *GRPCServer) RemoveShareMount(ctx context.Context, req *pbv1.RemoveShareMountRequest) (*pbv1.RemoveShareMountResponse, error) {
	if s.repo == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage repository is not initialized")
	}
	if req.GetGroupId() == "" || (req.GetMountId() == "" && req.GetLocalPath() == "") {
		return nil, status.Error(codes.InvalidArgument, "group_id and either mount_id or local_path are required")
	}

	localPath := req.GetLocalPath()
	if localPath != "" {
		if norm, err := normalizeLocalMountPath(localPath); err == nil {
			localPath = norm
		}
	}

	if mounts, lerr := s.repo.ListShareMounts(ctx, req.GetGroupId()); lerr == nil {
		for _, m := range mounts {
			match := (req.GetMountId() != "" && m.MountID == req.GetMountId()) ||
				(localPath != "" && m.LocalPath == localPath)
			if !match {
				continue
			}
			if m.GlobalShareID != "" {
				return nil, status.Errorf(codes.FailedPrecondition,
					"mount %s is derived from global share %s; use SetGroupShareOverride to disable it for this group",
					m.MountID, m.GlobalShareID)
			}
		}
	}

	removed, err := s.repo.DeleteShareMount(ctx, req.GetGroupId(), req.GetMountId(), localPath)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "share mount not found in group %s", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "remove share mount: %v", err)
	}

	if s.watcher != nil {
		s.watcher.RemoveMount(removed.GroupID, removed.LocalPath)
	}
	// Drop active seeding swarm cleanly (NEVER delete user-owned ShareMount files on disk!).
	if s.swarm != nil && len(removed.InfoHashV2) == sha256.Size {
		_ = s.swarm.DropSwarm(ctx, removed.GroupID, removed.InfoHashV2, false)
	}

	revoked := false
	if req.GetRevokeManifest() && len(removed.InfoHashV2) == sha256.Size {
		if m, merr := s.repo.GetManifestByInfoHash(ctx, removed.GroupID, removed.InfoHashV2); merr == nil && m != nil {
			if _, rerr := s.groups.RevokeManifest(ctx, removed.GroupID, m.ManifestId); rerr == nil {
				revoked = true
			}
		}
	}

	var warnings []string
	if removed.GlobalShareID == "" && s.repo != nil {
		if _, gerr := s.repo.GetGlobalShareMountByPath(ctx, removed.LocalPath); gerr == nil {
			warnings = append(warnings, "path is also a registered global share; it will be re-materialized by the next reconcile")
		}
	}
	if s.globalShares != nil {
		s.globalShares.EnqueueGroup(removed.GroupID)
	}

	return &pbv1.RemoveShareMountResponse{
		RemovedMount:    shareMountToProto(*removed),
		ManifestRevoked: revoked,
		Warnings:        warnings,
	}, nil
}

func (s *GRPCServer) ListStorageLeases(ctx context.Context, req *pbv1.ListPoolLeasesRequest) (*pbv1.ListPoolLeasesResponse, error) {
	return s.ListPoolLeases(ctx, req)
}

func (s *GRPCServer) GetSwarmHealth(ctx context.Context, req *pbv1.GetSwarmStatusRequest) (*pbv1.GetSwarmStatusResponse, error) {
	return s.GetSwarmStatus(ctx, req)
}

func (s *GRPCServer) GetPeerAccounting(ctx context.Context, req *pbv1.GetPeerAccountingRequest) (*pbv1.GetPeerAccountingResponse, error) {
	if s.contracts == nil {
		return nil, status.Error(codes.FailedPrecondition, "contract engine is not initialized")
	}
	if req.GetGroupId() == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	snap, err := s.contracts.GetContractStatus(ctx, req.GetGroupId())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %s not found", req.GetGroupId())
		}
		return nil, status.Errorf(codes.Internal, "get peer accounting: %v", err)
	}

	filterUser := strings.TrimSpace(req.GetUserId())
	out := make([]*pbv1.PeerAccountingInfo, 0, len(snap.Standings))
	for _, st := range snap.Standings {
		if filterUser != "" && st.UserID != filterUser {
			continue
		}
		ratio := st.EffectiveRatio
		if math.IsInf(ratio, 0) || math.IsNaN(ratio) {
			ratio = -1
		}
		out = append(out, &pbv1.PeerAccountingInfo{
			GroupId:         st.GroupID,
			UserId:          st.UserID,
			BytesUploaded:   st.BytesUploaded,
			BytesDownloaded: st.BytesDownloaded,
			GbHoursSeeded:   st.GBHoursSeeded,
			MissedAudits:    st.MissedAudits,
			CreditRevoked:   st.CreditRevoked,
			EffectiveRatio:  ratio,
			DownloadAllowed: st.DownloadAllowed,
			UpdatedAt:       st.UpdatedAt,
		})
	}
	return &pbv1.GetPeerAccountingResponse{Records: out}, nil
}

func (s *GRPCServer) WatchEvents(req *pbv1.WatchEventsRequest, stream pbv1.DaemonService_WatchEventsServer) error {
	ctx := stream.Context()
	groupFilter := make(map[string]struct{}, len(req.GetGroupIds()))
	for _, gid := range req.GetGroupIds() {
		if trimmed := strings.TrimSpace(gid); trimmed != "" {
			groupFilter[trimmed] = struct{}{}
		}
	}

	evCh, err := s.groups.SubscribeAllEvents(ctx, req.GetGroupIds())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return status.Errorf(codes.NotFound, "watch events: %v", err)
		}
		return status.Errorf(codes.InvalidArgument, "watch events: %v", err)
	}

	var (
		swarmTickCh <-chan time.Time
		swarmTicker *time.Ticker
		lastSwarms  = make(map[string]string)
	)
	if req.GetIncludeSwarmProgress() && s.swarm != nil {
		interval := time.Duration(req.GetSwarmPollIntervalMs()) * time.Millisecond
		if interval <= 0 {
			interval = time.Second
		}
		if interval < 50*time.Millisecond {
			interval = 50 * time.Millisecond
		}
		swarmTicker = time.NewTicker(interval)
		defer swarmTicker.Stop()
		swarmTickCh = swarmTicker.C
	}

	for {
		select {
		case <-ctx.Done():
			return nil

		case ev, ok := <-evCh:
			if !ok {
				return nil
			}
			we := s.buildWatchEventFromGroupEvent(ev)
			if err := stream.Send(we); err != nil {
				return err
			}

		case <-swarmTickCh:
			for _, st := range s.swarm.ListActiveSwarms() {
				if len(groupFilter) > 0 {
					if _, ok := groupFilter[st.GroupID]; !ok {
						continue
					}
				}
				key := st.GroupID + "|" + st.InfoHashV2Hex
				sig := fmt.Sprintf("%d/%d/%d/%d/%t/%t", st.CompletedBytes, st.TotalBytes, st.ActivePeers, st.ConnectedSeeders, st.IsSeeding, st.Complete)
				if lastSwarms[key] == sig {
					continue
				}
				lastSwarms[key] = sig
				if err := stream.Send(&pbv1.WatchEvent{
					Kind:        pbv1.WatchEventKind_WATCH_EVENT_KIND_SWARM_PROGRESS,
					GroupId:     st.GroupID,
					Timestamp:   time.Now().UTC().Unix(),
					SwarmStatus: swarmStatsToProto(st),
				}); err != nil {
					return err
				}
			}
		}
	}
}

func (s *GRPCServer) buildWatchEventFromGroupEvent(ev *pbv1.GroupEvent) *pbv1.WatchEvent {
	we := &pbv1.WatchEvent{
		Kind:      pbv1.WatchEventKind_WATCH_EVENT_KIND_GROUP_EVENT,
		GroupId:   ev.GetGroupId(),
		Timestamp: ev.GetTimestamp(),
		GroupEvent: &pbv1.GroupEventRecord{
			Event:  ev,
			IsHead: true,
		},
	}

	switch ev.GetEventType() {
	case "MANIFEST_PUBLISH":
		var m pbv1.ContentManifest
		if err := proto.Unmarshal(ev.GetPayload(), &m); err == nil {
			we.StreamUrls = s.manifestStreamURLs(ev.GetGroupId(), &m)
		}
	case "CHANNEL_RELEASE":
		var rel pbv1.ChannelReleaseEvent
		if err := proto.Unmarshal(ev.GetPayload(), &rel); err == nil {
			we.Kind = pbv1.WatchEventKind_WATCH_EVENT_KIND_CHANNEL_RELEASE
			we.ChannelRelease = &pbv1.ChannelReleaseInfo{
				Release: &rel,
				GroupId: ev.GetGroupId(),
			}
			we.StreamUrls = s.manifestStreamURLs(ev.GetGroupId(), rel.GetManifest())
		}
	}
	return we
}

func (s *GRPCServer) manifestStreamURLs(groupID string, m *pbv1.ContentManifest) []string {
	if s.httpStreamBaseURL == "" || m == nil {
		return nil
	}
	var urls []string
	for _, f := range m.GetFiles() {
		if len(f.GetPiecesRoot()) != sha256.Size {
			continue
		}
		urls = append(urls, BuildStreamURL(s.httpStreamBaseURL, groupID, hex.EncodeToString(f.GetPiecesRoot())))
	}
	return urls
}

func channelRecordToProto(rec storage.ChannelRecord) *pbv1.ChannelInfo {
	return &pbv1.ChannelInfo{
		Channel:        rec.Channel,
		Subscribed:     rec.Subscribed,
		AutoSeed:       rec.AutoSeed,
		LatestSequence: rec.LatestSequence,
	}
}

func normalizeLocalMountPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	if resolved, rerr := filepath.EvalSymlinks(abs); rerr == nil {
		return filepath.Clean(resolved), nil
	}
	return abs, nil
}

func deriveMountID(groupID, absPath string) string {
	sum := sha256.Sum256([]byte(groupID + "|" + absPath))
	return hex.EncodeToString(sum[:16])
}

func shareMountToProto(m storage.ShareMountRecord) *pbv1.ShareMountInfo {
	origin := pbv1.ShareMountOrigin_SHARE_MOUNT_ORIGIN_EXPLICIT
	if m.GlobalShareID != "" {
		origin = pbv1.ShareMountOrigin_SHARE_MOUNT_ORIGIN_GLOBAL
	}
	return &pbv1.ShareMountInfo{
		MountId:              m.MountID,
		LocalPath:            m.LocalPath,
		GroupId:              m.GroupID,
		RequestProactiveSeed: m.RequestProactiveSeed,
		SwarmVisibility:      m.SwarmVisibility,
		InfoHashV2Hex:        hex.EncodeToString(m.InfoHashV2),
		InfoHashV1Hex:        hex.EncodeToString(m.InfoHashV1),
		LastIndexedAt:        m.LastIndexedAt,
		Origin:               origin,
		GlobalShareId:        m.GlobalShareID,
	}
}

func swarmStatsToProto(st data.SwarmStats) *pbv1.SwarmStatus {
	return &pbv1.SwarmStatus{
		GroupId:          st.GroupID,
		InfoHashV2Hex:    st.InfoHashV2Hex,
		InfoHashV1Hex:    st.InfoHashV1Hex,
		SwarmVisibility:  st.Visibility,
		ClientPlane:      st.ClientPlane,
		TotalBytes:       uint64(max(st.TotalBytes, 0)),
		CompletedBytes:   uint64(max(st.CompletedBytes, 0)),
		BytesUploaded:    uint64(max(st.BytesUploaded, 0)),
		BytesDownloaded:  uint64(max(st.BytesDownloaded, 0)),
		ActivePeers:      uint32(max(st.ActivePeers, 0)),
		ConnectedSeeders: uint32(max(st.ConnectedSeeders, 0)),
		IsSeeding:        st.IsSeeding,
		Complete:         st.Complete,
	}
}

// Milestone 7: Multi-Device Identity, Pairing (QR/SAS) & Key Recovery RPC handlers

func (s *GRPCServer) CreatePairingSession(ctx context.Context, req *pbv1.CreatePairingSessionRequest) (*pbv1.CreatePairingSessionResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Pairing == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity pairing service is not initialized")
	}
	var ttl time.Duration
	if req.GetTtlSeconds() > 0 {
		ttl = time.Duration(req.GetTtlSeconds()) * time.Second
	}
	info, err := s.identityMgr.Pairing.CreatePairingSession(ctx, ttl, req.GetDeviceName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create pairing session: %v", err)
	}
	return &pbv1.CreatePairingSessionResponse{Session: info}, nil
}

func (s *GRPCServer) JoinPairingSession(ctx context.Context, req *pbv1.JoinPairingSessionRequest) (*pbv1.JoinPairingSessionResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Pairing == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity pairing service is not initialized")
	}
	if strings.TrimSpace(req.GetPairingUri()) == "" {
		return nil, status.Error(codes.InvalidArgument, "pairing_uri is required")
	}
	info, err := s.identityMgr.Pairing.JoinPairingSession(ctx, req.GetPairingUri(), req.GetDeviceName())
	if err != nil {
		if errors.Is(err, identity.ErrPairingSessionExpired) {
			return nil, status.Errorf(codes.DeadlineExceeded, "join pairing session: %v", err)
		}
		return nil, status.Errorf(codes.InvalidArgument, "join pairing session: %v", err)
	}
	return &pbv1.JoinPairingSessionResponse{Session: info}, nil
}

func (s *GRPCServer) ConfirmPairingSAS(ctx context.Context, req *pbv1.ConfirmPairingSASRequest) (*pbv1.ConfirmPairingSASResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Pairing == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity pairing service is not initialized")
	}
	if strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	info, err := s.identityMgr.Pairing.ConfirmPairingSAS(ctx, req.GetSessionId(), req.GetAccept(), req.GetExpectedSas())
	if err != nil {
		switch {
		case errors.Is(err, identity.ErrPairingSessionNotFound):
			return nil, status.Errorf(codes.NotFound, "confirm pairing: %v", err)
		case errors.Is(err, identity.ErrPairingSessionExpired):
			return nil, status.Errorf(codes.DeadlineExceeded, "confirm pairing: %v", err)
		case errors.Is(err, identity.ErrSASMismatch):
			return nil, status.Errorf(codes.PermissionDenied, "confirm pairing: %v", err)
		default:
			return nil, status.Errorf(codes.InvalidArgument, "confirm pairing: %v", err)
		}
	}
	return &pbv1.ConfirmPairingSASResponse{Session: info}, nil
}

func (s *GRPCServer) GetPairingSession(_ context.Context, req *pbv1.GetPairingSessionRequest) (*pbv1.GetPairingSessionResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Pairing == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity pairing service is not initialized")
	}
	if strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	info, err := s.identityMgr.Pairing.GetPairingSession(req.GetSessionId())
	if err != nil {
		if errors.Is(err, identity.ErrPairingSessionNotFound) {
			return nil, status.Errorf(codes.NotFound, "get pairing session: %v", err)
		}
		return nil, status.Errorf(codes.Internal, "get pairing session: %v", err)
	}
	return &pbv1.GetPairingSessionResponse{Session: info}, nil
}

func (s *GRPCServer) ListDevices(ctx context.Context, req *pbv1.ListDevicesRequest) (*pbv1.ListDevicesResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Revocation == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity revocation service is not initialized")
	}
	devices, err := s.identityMgr.Revocation.ListDevices(ctx, req.GetIncludeRevoked())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list devices: %v", err)
	}
	return &pbv1.ListDevicesResponse{Devices: devices}, nil
}

func (s *GRPCServer) RevokeDevice(ctx context.Context, req *pbv1.RevokeDeviceRequest) (*pbv1.RevokeDeviceResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Revocation == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity revocation service is not initialized")
	}
	if strings.TrimSpace(req.GetDeviceId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "device_id is required")
	}
	rev, notified, rotated, err := s.identityMgr.Revocation.RevokeDevice(ctx, req.GetDeviceId(), req.GetReason())
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "revoke device: device %s not found", req.GetDeviceId())
		}
		return nil, status.Errorf(codes.InvalidArgument, "revoke device: %v", err)
	}
	return &pbv1.RevokeDeviceResponse{
		Revocation:     rev,
		GroupsNotified: notified,
		GroupsRotated:  rotated,
	}, nil
}

func (s *GRPCServer) ExportMnemonic(_ context.Context, _ *pbv1.ExportMnemonicRequest) (*pbv1.ExportMnemonicResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Recovery == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity recovery service is not initialized")
	}
	userID, mnemonic, err := s.identityMgr.Recovery.ExportMnemonic()
	if err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "export mnemonic: %v", err)
	}
	return &pbv1.ExportMnemonicResponse{
		UserId:   userID,
		Mnemonic: mnemonic,
	}, nil
}

func (s *GRPCServer) RecoverFromMnemonic(ctx context.Context, req *pbv1.RecoverFromMnemonicRequest) (*pbv1.RecoverFromMnemonicResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Recovery == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity recovery service is not initialized")
	}
	if strings.TrimSpace(req.GetMnemonic()) == "" {
		return nil, status.Error(codes.InvalidArgument, "mnemonic is required")
	}
	userID, devID, cert, err := s.identityMgr.Recovery.RecoverFromMnemonic(ctx, req.GetMnemonic(), req.GetDeviceName())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "recover from mnemonic: %v", err)
	}
	return &pbv1.RecoverFromMnemonicResponse{
		UserId:            userID,
		DeviceId:          devID,
		DeviceCertificate: cert,
	}, nil
}

func (s *GRPCServer) CreateSocialRecoveryShares(ctx context.Context, req *pbv1.CreateSocialRecoverySharesRequest) (*pbv1.CreateSocialRecoverySharesResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Recovery == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity recovery service is not initialized")
	}
	if req.GetThreshold() < 2 || len(req.GetCustodianUserIds()) < int(req.GetThreshold()) {
		return nil, status.Error(codes.InvalidArgument, "threshold must be >= 2 and <= number of custodian_user_ids")
	}
	recID, shares, delivered, err := s.identityMgr.Recovery.CreateSocialRecoveryShares(
		ctx,
		req.GetThreshold(),
		req.GetCustodianUserIds(),
		req.GetCustodianAddrs(),
		req.GetRecoveryPassphrase(),
	)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "create social recovery shares: %v", err)
	}
	return &pbv1.CreateSocialRecoverySharesResponse{
		RecoveryId:          recID,
		OwnerUserId:         s.host.Identity().UserID(),
		Threshold:           req.GetThreshold(),
		TotalShares:         uint32(len(shares)),
		DeliveredCustodians: delivered,
		Shares:              shares,
	}, nil
}

func (s *GRPCServer) RecoverFromSocialShares(ctx context.Context, req *pbv1.RecoverFromSocialSharesRequest) (*pbv1.RecoverFromSocialSharesResponse, error) {
	if s.identityMgr == nil || s.identityMgr.Recovery == nil {
		return nil, status.Error(codes.FailedPrecondition, "identity recovery service is not initialized")
	}
	if len(req.GetCustodianAddrs()) == 0 && len(req.GetSharePayloads()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one custodian_addr or share_payload is required")
	}
	userID, devID, cert, used, err := s.identityMgr.Recovery.RecoverFromSocialShares(
		ctx,
		req.GetOwnerUserId(),
		req.GetRecoveryId(),
		req.GetCustodianAddrs(),
		req.GetSharePayloads(),
		req.GetRecoveryPassphrase(),
		req.GetDeviceName(),
	)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "recover from social shares: %v", err)
	}
	return &pbv1.RecoverFromSocialSharesResponse{
		UserId:            userID,
		DeviceId:          devID,
		DeviceCertificate: cert,
		SharesUsed:        used,
	}, nil
}

// Milestone 8: Production NAT Traversal, Bandwidth Governance, Storage Hygiene & Diagnostics RPC handlers

func (s *GRPCServer) GetBandwidthPolicy(_ context.Context, _ *pbv1.GetBandwidthPolicyRequest) (*pbv1.GetBandwidthPolicyResponse, error) {
	if s.bandwidthGov == nil {
		return nil, status.Error(codes.FailedPrecondition, "bandwidth governor is not initialized")
	}
	return &pbv1.GetBandwidthPolicyResponse{
		Policy: s.bandwidthGov.Policy(),
	}, nil
}

func (s *GRPCServer) SetBandwidthPolicy(ctx context.Context, req *pbv1.SetBandwidthPolicyRequest) (*pbv1.SetBandwidthPolicyResponse, error) {
	if s.bandwidthGov == nil {
		return nil, status.Error(codes.FailedPrecondition, "bandwidth governor is not initialized")
	}
	policy, err := s.bandwidthGov.SetPolicy(req.GetPolicy())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "set bandwidth policy: %v", err)
	}
	if s.repo != nil {
		if perr := s.repo.UpsertBandwidthPolicy(ctx, policy); perr != nil {
			return nil, status.Errorf(codes.Internal, "persist bandwidth policy: %v", perr)
		}
	}
	return &pbv1.SetBandwidthPolicyResponse{
		Policy: policy,
	}, nil
}

func (s *GRPCServer) GetDiagnostics(ctx context.Context, req *pbv1.GetDiagnosticsRequest) (*pbv1.GetDiagnosticsResponse, error) {
	if s.diagCollector == nil {
		return nil, status.Error(codes.FailedPrecondition, "diagnostics collector is not initialized")
	}
	snap, err := s.diagCollector.SnapshotPage(ctx, diag.PageOptions{
		ConnectionsOffset: req.GetConnectionsOffset(),
		ConnectionsLimit:  req.GetConnectionsLimit(),
		TrackersOffset:    req.GetTrackersOffset(),
		TrackersLimit:     req.GetTrackersLimit(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get diagnostics: %v", err)
	}
	return snap.ToProto(), nil
}

// RunPortReachabilityTest executes the Milestone 16.1 bounded port reachability
// self-test. Precondition verdicts are returned as data (OK + verdict), never as
// gRPC errors; only malformed requests and internal failures are errors.
func (s *GRPCServer) RunPortReachabilityTest(ctx context.Context, req *pbv1.RunPortReachabilityTestRequest) (*pbv1.RunPortReachabilityTestResponse, error) {
	if s.reachability == nil {
		return nil, status.Error(codes.FailedPrecondition, "port reachability self-test is not initialized")
	}
	transports := make([]ppnet.ReachabilityTestTransport, 0, len(req.GetTransports()))
	for _, transport := range req.GetTransports() {
		mapped, ok := ppnet.ReachabilityTransportFromProto(transport)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "unknown reachability transport %v", transport)
		}
		transports = append(transports, mapped)
	}
	timeout := time.Duration(req.GetTimeoutMs()) * time.Millisecond
	result, err := s.reachability.RunTest(ctx, reach.Request{
		Transports: transports,
		Timeout:    timeout,
	})
	if err != nil {
		var requestErr *ppnet.ReachabilityRequestError
		if errors.As(err, &requestErr) {
			return nil, status.Errorf(codes.InvalidArgument, "run port reachability test: %v", err)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, status.FromContextError(err).Err()
		}
		return nil, status.Errorf(codes.Internal, "run port reachability test: %v", err)
	}
	return &pbv1.RunPortReachabilityTestResponse{
		Result: ppnet.ReachabilityTestResultToProto(result, time.Now()),
	}, nil
}

func (s *GRPCServer) RunStorageGC(ctx context.Context, req *pbv1.RunStorageGCRequest) (*pbv1.RunStorageGCResponse, error) {
	if s.storageGC == nil {
		return nil, status.Error(codes.FailedPrecondition, "storage gc is not initialized")
	}
	res, err := s.storageGC.RunOnce(ctx, req.GetDryRun())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "run storage gc: %v", err)
	}
	return &pbv1.RunStorageGCResponse{
		CompletedAt:      res.CompletedAt,
		ReclaimedBytes:   res.ReclaimedBytes,
		ReclaimedFiles:   res.ReclaimedFiles,
		StreamCacheBytes: res.StreamCacheBytes,
		GroupPoolBytes:   res.GroupPoolBytes,
	}, nil
}

func (s *GRPCServer) RunIntegrityAudit(ctx context.Context, req *pbv1.RunIntegrityAuditRequest) (*pbv1.RunIntegrityAuditResponse, error) {
	if s.integrityAuditor == nil {
		return nil, status.Error(codes.FailedPrecondition, "integrity auditor is not initialized")
	}
	res, err := s.integrityAuditor.RunOnce(ctx, req.GetGroupId(), !req.GetSkipRepair())
	if err != nil && res == nil {
		return nil, status.Errorf(codes.Internal, "run integrity audit: %v", err)
	}
	return &pbv1.RunIntegrityAuditResponse{
		CompletedAt:        res.CompletedAt,
		FilesChecked:       res.FilesChecked,
		ChunksChecked:      res.ChunksChecked,
		CorruptedChunks:    res.CorruptedChunks,
		RepairedChunks:     res.RepairedChunks,
		UnrepairableChunks: res.UnrepairableChunks,
	}, nil
}

// Milestone 9: Ephemeral Group Sessions (Listening Parties) & Local Stremio Addon Bridge RPC handlers

func (s *GRPCServer) JoinGroupSession(ctx context.Context, req *pbv1.JoinGroupSessionRequest) (*pbv1.JoinGroupSessionResponse, error) {
	if s.sessionMgr == nil {
		return nil, status.Error(codes.FailedPrecondition, "session manager is not initialized")
	}
	if strings.TrimSpace(req.GetGroupId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	state, err := s.sessionMgr.JoinGroupSession(ctx, req.GetGroupId(), req.GetDisplayName())
	if err != nil {
		return nil, mapSessionGRPCError("join group session", err)
	}
	return &pbv1.JoinGroupSessionResponse{State: state}, nil
}

func (s *GRPCServer) LeaveGroupSession(ctx context.Context, req *pbv1.LeaveGroupSessionRequest) (*pbv1.LeaveGroupSessionResponse, error) {
	if s.sessionMgr == nil {
		return nil, status.Error(codes.FailedPrecondition, "session manager is not initialized")
	}
	if strings.TrimSpace(req.GetGroupId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id is required")
	}
	left, err := s.sessionMgr.LeaveGroupSession(ctx, req.GetGroupId())
	if err != nil {
		return nil, mapSessionGRPCError("leave group session", err)
	}
	return &pbv1.LeaveGroupSessionResponse{
		GroupId: req.GetGroupId(),
		Left:    left,
	}, nil
}

func (s *GRPCServer) SendSessionCommand(ctx context.Context, req *pbv1.SendSessionCommandRequest) (*pbv1.SendSessionCommandResponse, error) {
	if s.sessionMgr == nil {
		return nil, status.Error(codes.FailedPrecondition, "session manager is not initialized")
	}
	if strings.TrimSpace(req.GetGroupId()) == "" || req.GetCommand() == nil {
		return nil, status.Error(codes.InvalidArgument, "group_id and command are required")
	}
	state, err := s.sessionMgr.SendSessionCommand(ctx, req.GetGroupId(), req.GetCommand())
	if err != nil {
		return nil, mapSessionGRPCError("send session command", err)
	}
	return &pbv1.SendSessionCommandResponse{State: state}, nil
}

func (s *GRPCServer) GetGroupSession(_ context.Context, req *pbv1.GetGroupSessionRequest) (*pbv1.GetGroupSessionResponse, error) {
	if s.sessionMgr == nil {
		return nil, status.Error(codes.FailedPrecondition, "session manager is not initialized")
	}
	groupID := strings.TrimSpace(req.GetGroupId())
	if groupID == "" {
		active := s.sessionMgr.ListActiveSessions()
		return &pbv1.GetGroupSessionResponse{
			Active:         len(active) > 0,
			ActiveSessions: active,
		}, nil
	}
	state, ok := s.sessionMgr.GetGroupSession(groupID)
	if !ok {
		return &pbv1.GetGroupSessionResponse{Active: false}, nil
	}
	return &pbv1.GetGroupSessionResponse{
		Active:         true,
		State:          state,
		ActiveSessions: []*pbv1.SessionState{state},
	}, nil
}

func (s *GRPCServer) WatchGroupSession(req *pbv1.WatchGroupSessionRequest, stream pbv1.DaemonService_WatchGroupSessionServer) error {
	if s.sessionMgr == nil {
		return status.Error(codes.FailedPrecondition, "session manager is not initialized")
	}
	ctx := stream.Context()
	groupID := strings.TrimSpace(req.GetGroupId())
	ch := s.sessionMgr.Watch(ctx, groupID)

	// Immediately deliver current snapshot(s) so watchers start synchronized without waiting for the next mutation.
	if groupID != "" {
		if st, ok := s.sessionMgr.GetGroupSession(groupID); ok {
			if err := stream.Send(&pbv1.WatchGroupSessionEvent{
				Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_STATE_UPDATED,
				GroupId:     groupID,
				TimestampMs: time.Now().UTC().UnixMilli(),
				State:       st,
			}); err != nil {
				return err
			}
		}
	} else {
		for _, st := range s.sessionMgr.ListActiveSessions() {
			if err := stream.Send(&pbv1.WatchGroupSessionEvent{
				Kind:        pbv1.SessionEventKind_SESSION_EVENT_KIND_STATE_UPDATED,
				GroupId:     st.GetGroupId(),
				TimestampMs: time.Now().UTC().UnixMilli(),
				State:       st,
			}); err != nil {
				return err
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

func (s *GRPCServer) GetStremioBridgeInfo(_ context.Context, _ *pbv1.GetStremioBridgeInfoRequest) (*pbv1.GetStremioBridgeInfoResponse, error) {
	if s.stremioBridge == nil || !s.stremioBridge.Enabled() {
		return &pbv1.GetStremioBridgeInfoResponse{Enabled: false}, nil
	}
	return &pbv1.GetStremioBridgeInfoResponse{
		Enabled:     true,
		ManifestUrl: s.stremioBridge.ManifestURL(),
		BaseUrl:     s.stremioBridge.AddonBaseURL(),
	}, nil
}

// GetMediaServerInfo reports the Core M34 opt-in media server status. It is a
// read-only surface: it never returns the credential, a key, or a filesystem path.
func (s *GRPCServer) RegisterCastStream(_ context.Context, req *pbv1.RegisterCastStreamRequest) (*pbv1.RegisterCastStreamResponse, error) {
	if s.mediaServer == nil {
		return nil, status.Error(codes.FailedPrecondition, "media server is disabled")
	}
	path, artPath, expires, err := s.mediaServer.RegisterCastStreamWithArt(
		req.GetStreamUrl(),
		req.GetContentType(),
		0,
		req.GetArtBytes(),
		req.GetArtMime(),
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &pbv1.RegisterCastStreamResponse{
		Path:          path,
		ExpiresAtUnix: expires.Unix(),
		ArtPath:       artPath,
	}, nil
}

func (s *GRPCServer) GetMediaServerInfo(_ context.Context, _ *pbv1.GetMediaServerInfoRequest) (*pbv1.GetMediaServerInfoResponse, error) {
	if s.mediaServer == nil {
		return &pbv1.GetMediaServerInfoResponse{Status: &pbv1.MediaServerStatus{Enabled: false}}, nil
	}
	st := s.mediaServer.Status()
	return &pbv1.GetMediaServerInfoResponse{Status: &pbv1.MediaServerStatus{
		Enabled:              st.Enabled,
		Bind:                 st.Bind,
		LanUrls:              st.LANURLs,
		DlnaEnabled:          st.DLNAEnabled,
		SubsonicEnabled:      st.SubsonicEnabled,
		CredentialConfigured: st.CredentialConfigured,
		Username:             st.Username,
		DisplayName:          st.DisplayName,
		ActiveStreams:        st.ActiveStreams,
		RequestsTotal:        st.RequestsTotal,
		BytesServedTotal:     st.BytesServedTotal,
	}}, nil
}

// Milestone 11: Debrid-to-Swarm Ingestion & Live Transfer Progress Telemetry RPC handlers

// OpenDebridPublicStream joins an external torrent exclusively on SwarmEngine's publicClient
// (NoUpload:false permanently enforced), begins immediate HTTPS-backed playback, and asynchronously
// verifies torrent pieces before reciprocally seeding them to public BitTorrent peers.
func (s *GRPCServer) OpenDebridPublicStream(ctx context.Context, req *pbv1.OpenDebridPublicStreamRequest) (*pbv1.OpenDebridPublicStreamResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if s.httpStreamBaseURL == "" {
		return nil, status.Error(codes.FailedPrecondition, "http streaming server is not configured")
	}
	info, err := s.swarm.OpenDebridPublicStream(ctx, data.DebridStreamRequest{
		InfoHash:    req.GetInfoHash(),
		MagnetURI:   req.GetMagnetUri(),
		Trackers:    req.GetTrackers(),
		FileIndex:   int(req.GetFileIndex()),
		FilePath:    req.GetFilePath(),
		SizeBytes:   req.GetSizeBytes(),
		HTTPSURL:    req.GetHttpsUrl(),
		MimeType:    req.GetMimeType(),
		HTTPHeaders: req.GetHttpHeaders(),
		Provenance:  libraryProvenanceHintFromProto(req.GetProvenance()),
	})
	if err != nil {
		return nil, mapDebridGRPCError("open debrid public stream", err)
	}
	if s.debridSource != nil && info.TransferID != "" {
		s.debridSource.ObserveTransferOpened(info.InfoHash, info.FileIndex, info.TransferID)
	}
	return &pbv1.OpenDebridPublicStreamResponse{
		TransferId:        info.TransferID,
		InfoHash:          info.InfoHash,
		FileIndex:         int32(info.FileIndex),
		FilePath:          info.FilePath,
		SizeBytes:         info.SizeBytes,
		MimeType:          info.MimeType,
		StreamUrl:         BuildExternalStreamURL(s.httpStreamBaseURL, info.InfoHash, info.FileIndex),
		ServedFromLibrary: info.ServedFromLibrary,
		LibraryContentId:  info.LibraryContentID,
		LibraryPath:       info.LibraryPath,
		SwarmStats: &pbv1.SwarmStats{
			Seeders:  info.Stats.Seeders,
			Leechers: info.Stats.Leechers,
			Peers:    info.Stats.Peers,
		},
		Transfer: info.Status,
	}, nil
}

// GetTransferStatus returns active and recently finished transfer snapshots, optionally filtered.
func (s *GRPCServer) GetTransferStatus(_ context.Context, req *pbv1.GetTransferStatusRequest) (*pbv1.GetTransferStatusResponse, error) {
	if s.swarm == nil || s.swarm.TransferTracker() == nil {
		return nil, status.Error(codes.FailedPrecondition, "transfer telemetry is not initialized")
	}
	filter, err := transferFilterFromProto(req.GetTransferId(), req.GetInfoHash(), req.GetPiecesRoot(), nil)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "get transfer status: %v", err)
	}
	transfers := s.swarm.TransferTracker().Snapshot(filter)
	if len(transfers) == 0 && (filter.TransferID != "" || filter.PiecesRootHex != "" || len(filter.InfoHashAliases) > 0) {
		return nil, status.Error(codes.NotFound, "transfer not found")
	}
	return &pbv1.GetTransferStatusResponse{Transfers: transfers}, nil
}

// WatchTransfers streams throttled live transfer telemetry until the client cancels.
func (s *GRPCServer) WatchTransfers(req *pbv1.WatchTransfersRequest, stream pbv1.DaemonService_WatchTransfersServer) error {
	if s.swarm == nil || s.swarm.TransferTracker() == nil {
		return status.Error(codes.FailedPrecondition, "transfer telemetry is not initialized")
	}
	filter, err := transferFilterFromProto(req.GetTransferId(), req.GetInfoHash(), req.GetPiecesRoot(), req.GetSourceKinds())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "watch transfers: %v", err)
	}
	minInterval := time.Duration(req.GetMinIntervalMs()) * time.Millisecond
	events := s.swarm.TransferTracker().Subscribe(stream.Context(), filter, minInterval)
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			if ev == nil || ev.GetStatus() == nil {
				continue
			}
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// CloseTransfer cancels an external public or Debrid transfer and optionally
// reclaims its stream_cache payload. Group/ISOLATED/shared lifecycles are rejected.
func (s *GRPCServer) CloseTransfer(ctx context.Context, req *pbv1.CloseTransferRequest) (*pbv1.CloseTransferResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	in := data.CloseTransferInput{
		TransferID: req.GetTransferId(),
		InfoHash:   req.GetInfoHash(),
		DropCache:  req.GetDropCache(),
	}
	if req.FileIndex != nil {
		fileIndex := *req.FileIndex
		in.FileIndex = &fileIndex
	}
	res, err := s.swarm.CloseTransfer(ctx, in)
	if err != nil {
		return nil, mapCloseTransferGRPCError("close transfer", err)
	}
	return &pbv1.CloseTransferResponse{
		InfoHash:          res.InfoHash,
		ClosedTransferIds: res.TransferIDs,
		ClosedCount:       uint32(len(res.TransferIDs)),
		ReclaimedBytes:    res.Reclaimed,
		AlreadyClosed:     res.AlreadyClosed,
		Warnings:          res.Warnings,
	}, nil
}

func mapCloseTransferGRPCError(op string, err error) error {
	switch {
	case errors.Is(err, data.ErrInvalidTransferRequest),
		errors.Is(err, data.ErrInvalidExternalTorrent),
		errors.Is(err, data.ErrInvalidFileIndex):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, data.ErrTransferNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, data.ErrTransferNotClosable),
		errors.Is(err, data.ErrTransferEngineClosed):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, data.ErrExternalStreamClosing), errors.Is(err, data.ErrDebridStreamClosing):
		return status.Errorf(codes.Aborted, "%s: %v", op, err)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	case errors.Is(err, context.Canceled):
		return status.Errorf(codes.Canceled, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

func transferFilterFromProto(transferID, infoHash, piecesRoot string, kinds []pbv1.TransferSourceKind) (data.TransferFilter, error) {
	filter := data.TransferFilter{
		TransferID:  strings.TrimSpace(transferID),
		SourceKinds: kinds,
	}
	if trimmed := strings.TrimSpace(infoHash); trimmed != "" {
		if len(trimmed) != 40 && len(trimmed) != 64 {
			return filter, errors.New("info_hash must be 40-char v1 or 64-char v2 hex")
		}
		if _, err := hex.DecodeString(trimmed); err != nil {
			return filter, errors.New("info_hash must be hexadecimal")
		}
		filter.InfoHashAliases = []string{strings.ToLower(trimmed)}
	}
	if trimmed := strings.TrimSpace(piecesRoot); trimmed != "" {
		if len(trimmed) != sha256.Size*2 {
			return filter, errors.New("pieces_root must be 64-char hex")
		}
		if _, err := hex.DecodeString(trimmed); err != nil {
			return filter, errors.New("pieces_root must be hexadecimal")
		}
		filter.PiecesRootHex = strings.ToLower(trimmed)
	}
	return filter, nil
}

func mapDebridGRPCError(op string, err error) error {
	switch {
	case errors.Is(err, data.ErrInvalidDebridSource),
		errors.Is(err, data.ErrDebridSchemeNotAllowed),
		errors.Is(err, data.ErrDebridLoopbackForbidden),
		errors.Is(err, data.ErrDebridSizeMismatch),
		// M28.2: the selection is validated against cached metainfo before any stream
		// is created, so an impossible file_index is a caller error, not a late transfer.
		errors.Is(err, data.ErrDebridFileIndexOutOfRange):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridTorrentConflict):
		return status.Errorf(codes.AlreadyExists, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridStreamNotFound), errors.Is(err, data.ErrExternalStreamNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridStreamClosing):
		return status.Errorf(codes.Aborted, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridStreamFailed):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridStreamLimitReached):
		// M28.3: the per-torrent open-file cap is a retryable resource condition, not a
		// malformed request; closing another file of the same torrent frees a slot.
		return status.Errorf(codes.ResourceExhausted, "%s: %v", op, err)
	case errors.Is(err, data.ErrDebridUpstream):
		return status.Errorf(codes.Unavailable, "%s: %v", op, err)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "%s: %v", op, err)
	case errors.Is(err, context.Canceled):
		return status.Errorf(codes.Canceled, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

func mapSessionGRPCError(op string, err error) error {
	switch {
	case errors.Is(err, storage.ErrNotFound):
		return status.Errorf(codes.NotFound, "%s: %v", op, err)
	case errors.Is(err, session.ErrNotHost), errors.Is(err, session.ErrUnauthorizedPeer):
		return status.Errorf(codes.PermissionDenied, "%s: %v", op, err)
	case errors.Is(err, session.ErrSessionNotJoined):
		return status.Errorf(codes.FailedPrecondition, "%s: %v", op, err)
	case errors.Is(err, session.ErrInvalidCommand):
		return status.Errorf(codes.InvalidArgument, "%s: %v", op, err)
	default:
		return status.Errorf(codes.Internal, "%s: %v", op, err)
	}
}

// ListSwarmPeers returns bounded, sanitized per-swarm peer detail (Core M32).
// An unknown swarm yields an empty list; malformed keys are InvalidArgument.
func (s *GRPCServer) ListSwarmPeers(ctx context.Context, req *pbv1.ListSwarmPeersRequest) (*pbv1.ListSwarmPeersResponse, error) {
	if s.swarm == nil {
		return nil, status.Error(codes.FailedPrecondition, "data plane is not initialized")
	}
	if strings.TrimSpace(req.GetGroupId()) == "" || strings.TrimSpace(req.GetInfoHashV2Hex()) == "" {
		return nil, status.Error(codes.InvalidArgument, "group_id and info_hash_v2_hex are required")
	}
	infoHashV2, err := hex.DecodeString(strings.TrimSpace(req.GetInfoHashV2Hex()))
	if err != nil || len(infoHashV2) != sha256.Size {
		return nil, status.Error(codes.InvalidArgument, "info_hash_v2_hex must be a 64-character hex SHA-256 hash")
	}
	snap, err := s.swarm.SwarmPeers(ctx, req.GetGroupId(), infoHashV2, int(req.GetLimit()))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list swarm peers: %v", err)
	}
	out := &pbv1.ListSwarmPeersResponse{
		GroupId:        snap.GroupID,
		InfoHashV2Hex:  snap.InfoHashV2Hex,
		ClientPlane:    snap.ClientPlane,
		ConnectedPeers: snap.Connected,
		Peers:          make([]*pbv1.SwarmPeerDetail, 0, len(snap.Peers)),
	}
	for _, peer := range snap.Peers {
		out.Peers = append(out.Peers, &pbv1.SwarmPeerDetail{
			PeerIdShort:      peer.PeerIDShort,
			Addr:             peer.Addr,
			Client:           peer.Client,
			ProgressPermille: peer.ProgressPermille,
			DownloadRateBps:  peer.DownloadRateBps,
			UploadRateBps:    peer.UploadRateBps,
			DownloadedBytes:  peer.DownloadedBytes,
			UploadedBytes:    peer.UploadedBytes,
			Seeder:           peer.Seeder,
			Relayed:          peer.Relayed,
			Encrypted:        peer.Encrypted,
			ConnectedAt:      peer.ConnectedAt,
		})
	}
	return out, nil
}
