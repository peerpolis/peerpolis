package contract

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/library"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultReconcileInterval is the canonical 60-second ContractEngine loop cadence (SPEC.md Section 4.4).
	DefaultReconcileInterval = 60 * time.Second
	// DefaultSeedboxReconcileInterval is the faster reconciliation cadence used in HeadlessSeedbox mode.
	DefaultSeedboxReconcileInterval = 30 * time.Second
	// DefaultMaxConcurrentPulls bounds concurrent proactive/channel auto-seed pulls on desktop nodes.
	DefaultMaxConcurrentPulls = 4
	// DefaultSeedboxMaxConcurrentPulls raises proactive/channel auto-seed concurrency on headless seedboxes.
	DefaultSeedboxMaxConcurrentPulls = 16
	// DefaultPEXSeedTTL bounds how long a PrivatePEX seeder announcement is considered fresh.
	DefaultPEXSeedTTL = 15 * time.Minute
	// AuditRevocationEventType is the signed GroupEvent type broadcast when a peer exceeds max_missed_audits.
	AuditRevocationEventType = "AUDIT_REVOCATION"
)

// ContractEngine defines the SPEC.md Section 6.2 autonomous contract enforcement interface.
type ContractEngine interface {
	Start(ctx context.Context) error
	ValidateSwarmVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract, requested pbv1.SwarmVisibility) error
	ValidateDownloadAllowed(ctx context.Context, groupID string, requesterUserID string) (bool, error)
	EvaluateProactivePush(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, channelID string) (shouldPoolSeed bool, err error)
	RunRedundancyHealCycle(ctx context.Context, groupID string) error
	RunAuditCycle(ctx context.Context, groupID string) error
	EnforcePoolQuotas(ctx context.Context, groupID string) (reclaimedBytes uint64, err error)
}

// ObservedSeeder represents a fresh PrivatePEX seeder sighting passed across the Control/Contract boundary.
type ObservedSeeder struct {
	GroupID     string
	InfoHashV2  []byte
	PeerID      string
	UserID      string
	DirectAddrs []string
	Timestamp   int64
}

// ControlBridge decouples internal/contract from internal/control (preventing circular imports).
type ControlBridge interface {
	OnlineGroupUsers(ctx context.Context, groupID string) ([]string, error)
	ObservedSeeders(groupID string, infoHashV2 []byte, maxAge time.Duration) []ObservedSeeder
	PeerUserID(peerID string) (string, bool)
	UserPeerIDs(userID string) []string
	PublishEvent(ctx context.Context, groupID string, eventType string, payload []byte) (*pbv1.GroupEvent, error)
}

// SwarmHealthSnapshot mirrors Data Plane swarm telemetry without importing internal/data.
type SwarmHealthSnapshot struct {
	GroupID          string
	InfoHashV2Hex    string
	TotalBytes       int64
	CompletedBytes   int64
	BytesUploaded    int64
	BytesDownloaded  int64
	ActivePeers      int
	ConnectedSeeders int
	IsSeeding        bool
	Complete         bool
}

// PoolSwarmHandle represents an active pool/backup swarm handle returned by SwarmBridge.
type PoolSwarmHandle interface {
	WaitComplete(ctx context.Context) error
	Stats() SwarmHealthSnapshot
}

// SwarmBridge decouples internal/contract from internal/data (preventing circular imports).
type SwarmBridge interface {
	EnsurePoolSwarm(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, destDir string) (PoolSwarmHandle, error)
	AddGroupPeer(ctx context.Context, groupID string, infoHashV2 []byte, libp2pPeerID string, directAddrs []string, isSeeder bool) error
	DropSwarm(ctx context.Context, groupID string, infoHashV2 []byte, deleteData bool) error
	SwarmHealth(ctx context.Context, groupID string, infoHashV2 []byte) (SwarmHealthSnapshot, error)
	DedupBlobPath(piecesRoot []byte) (string, bool)
	ReadDedupBlock(piecesRoot []byte, blockIndex uint32) ([]byte, error)
}

// AuditCycleStats summarizes the results of a Proof-of-Storage audit pass for a group.
type AuditCycleStats struct {
	GroupID          string
	ChallengesSent   uint32
	ChallengesPassed uint32
	ChallengesFailed uint32
	CreditsRevoked   uint32
	LeasesFlagged    uint32
}

// ContractStatusSnapshot summarizes active SLA parameters, pool utilization, and peer standings.
type ContractStatusSnapshot struct {
	GroupID           string
	Contract          *pbv1.GroupContract
	LocalPoolCapBytes uint64
	PoolUsedBytes     uint64
	LeaseCount        uint32
	Standings         []PeerStanding
}

// EngineConfig configures ContractEngine lifecycle intervals, audit deadlines, seedbox concurrency, and test hooks.
type EngineConfig struct {
	GroupPoolDir string
	// Library is the daemon's unified content library. When set, manifests whose files are all
	// already held in the library are seeded in place through reference leases instead of being
	// copied into the collective pool. It may be nil when no library is configured.
	Library            *library.Service
	ReconcileInterval  time.Duration
	AuditTimeout       time.Duration
	PEXSeedTTL         time.Duration
	HeadlessSeedbox    bool
	MaxConcurrentPulls int
	Clock              func() time.Time
	Logger             *slog.Logger
}

type auditRevocationPayload struct {
	GroupID       string `json:"group_id"`
	TargetUserID  string `json:"target_user_id"`
	InfoHashV2Hex string `json:"info_hash_v2_hex"`
	PiecesRootHex string `json:"pieces_root_hex"`
	MissedAudits  uint32 `json:"missed_audits"`
	CreditRevoked bool   `json:"credit_revoked"`
	Timestamp     int64  `json:"timestamp"`
}

// Engine implements ContractEngine, managing Push-to-Pool seeding, Tier 0 personal sync,
// swarm redundancy healing, pool quota/TTL garbage collection, collective reciprocity accounting,
// and /peerpolis/audit/1.0.0 Proof-of-Storage audits.
type Engine struct {
	identity *ppcrypto.Identity
	repo     *storage.Repository
	control  ControlBridge
	swarm    SwarmBridge
	library  *library.Service
	ledger   *AccountingLedger
	auditor  *Auditor

	poolDir           string
	reconcileInterval time.Duration
	pexSeedTTL        time.Duration
	headlessSeedbox   bool
	pullSem           chan struct{}
	clock             func() time.Time
	logger            *slog.Logger

	mu                     sync.Mutex
	ctx                    context.Context
	cancel                 context.CancelFunc
	wg                     sync.WaitGroup
	inFlightPulls          map[string]struct{}            // key: groupID|infoHashHex
	firstUnderReplicatedAt map[string]time.Time           // key: groupID|infoHashHex
	lastAuditAt            map[string]time.Time           // key: groupID
	lastGBHoursTick        map[string]time.Time           // key: groupID
	lastUploadBytes        map[string]int64               // key: groupID|infoHashHex
	revokedSeeders         map[string]map[string]struct{} // key: groupID|infoHashHex -> set of failed userIDs
	closed                 bool
}

var _ ContractEngine = (*Engine)(nil)

// NewEngine constructs a ContractEngine and registers the /peerpolis/audit/1.0.0 stream handler
// on libp2pHost (when non-nil).
func NewEngine(
	libp2pHost host.Host,
	identity *ppcrypto.Identity,
	repo *storage.Repository,
	ctrl ControlBridge,
	swarm SwarmBridge,
	cfg EngineConfig,
) (*Engine, error) {
	if identity == nil || repo == nil {
		return nil, errors.New("new contract engine: identity and repository are required")
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	reconcileInterval := cfg.ReconcileInterval
	if reconcileInterval <= 0 {
		if cfg.HeadlessSeedbox {
			reconcileInterval = DefaultSeedboxReconcileInterval
		} else {
			reconcileInterval = DefaultReconcileInterval
		}
	}
	maxPulls := cfg.MaxConcurrentPulls
	if maxPulls <= 0 {
		if cfg.HeadlessSeedbox {
			maxPulls = DefaultSeedboxMaxConcurrentPulls
		} else {
			maxPulls = DefaultMaxConcurrentPulls
		}
	}
	pexTTL := cfg.PEXSeedTTL
	if pexTTL <= 0 {
		pexTTL = DefaultPEXSeedTTL
	}

	ledger, err := NewAccountingLedger(repo, clock)
	if err != nil {
		return nil, fmt.Errorf("new contract engine: %w", err)
	}

	engCtx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		identity:               identity,
		repo:                   repo,
		control:                ctrl,
		swarm:                  swarm,
		library:                cfg.Library,
		ledger:                 ledger,
		poolDir:                filepath.Clean(cfg.GroupPoolDir),
		reconcileInterval:      reconcileInterval,
		pexSeedTTL:             pexTTL,
		headlessSeedbox:        cfg.HeadlessSeedbox,
		pullSem:                make(chan struct{}, maxPulls),
		clock:                  clock,
		logger:                 logger,
		ctx:                    engCtx,
		cancel:                 cancel,
		inFlightPulls:          make(map[string]struct{}),
		firstUnderReplicatedAt: make(map[string]time.Time),
		lastAuditAt:            make(map[string]time.Time),
		lastGBHoursTick:        make(map[string]time.Time),
		lastUploadBytes:        make(map[string]int64),
		revokedSeeders:         make(map[string]map[string]struct{}),
	}

	auditor, err := NewAuditor(libp2pHost, identity, repo, e, AuditorConfig{
		Timeout: cfg.AuditTimeout,
		Clock:   clock,
		Logger:  logger,
	})
	if err != nil {
		cancel()
		return nil, fmt.Errorf("new contract engine: %w", err)
	}
	e.auditor = auditor
	return e, nil
}

// Ledger returns the underlying collective reciprocity AccountingLedger.
func (e *Engine) Ledger() *AccountingLedger {
	return e.ledger
}

// Auditor returns the underlying Proof-of-Storage Auditor.
func (e *Engine) Auditor() *Auditor {
	return e.auditor
}

// Start runs the background ContractEngine reconciliation loop until ctx is canceled.
func (e *Engine) Start(ctx context.Context) error {
	defer e.Close()

	// Restore any persisted pool/backup leases so seeding resumes cleanly across daemon restarts.
	e.restorePersistedLeases(ctx)

	// Run an initial reconciliation pass immediately.
	if err := e.ReconcileAll(ctx); err != nil && !errors.Is(err, context.Canceled) {
		e.logger.Warn("contract engine initial reconcile error", "err", err)
	}

	ticker := time.NewTicker(e.reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-e.ctx.Done():
			return nil
		case <-ticker.C:
			if err := e.ReconcileAll(ctx); err != nil && !errors.Is(err, context.Canceled) {
				e.logger.Warn("contract engine reconcile error", "err", err)
			}
		}
	}
}

// Close cancels internal background tasks, unregisters /peerpolis/audit/1.0.0, and waits for goroutines.
func (e *Engine) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	e.mu.Unlock()

	e.cancel()
	if e.auditor != nil {
		e.auditor.Close()
	}
	e.wg.Wait()
}

// ValidateSwarmVisibility enforces SPEC.md Section 2.3 visibility and allow_public_swarm_bridge locks.
func (e *Engine) ValidateSwarmVisibility(tier pbv1.GroupTier, contract *pbv1.GroupContract, requested pbv1.SwarmVisibility) error {
	return ValidateSwarmVisibility(tier, contract, requested)
}

// ValidateDownloadAllowed evaluates whether requesterUserID is permitted to download from the local peer
// under groupID's active RatioPolicy. Used strictly on private group admission (AuthTransport);
// publicClient never calls this and always maintains reciprocal uploading.
func (e *Engine) ValidateDownloadAllowed(ctx context.Context, groupID string, requesterUserID string) (bool, error) {
	if groupID == "" || requesterUserID == "" {
		return false, errors.New("validate download allowed: group_id and requester_user_id are required")
	}
	if requesterUserID == e.identity.UserID() {
		return true, nil
	}

	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return false, fmt.Errorf("validate download allowed %s: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return false, nil
	}

	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if errors.Is(err, storage.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("validate download allowed %s: load contract: %w", groupID, err)
	}
	if activeContract.RatioPolicy == pbv1.RatioPolicy_RATIO_POLICY_FREELEECH {
		return true, nil
	}

	standing, err := e.ledger.EvaluateUser(ctx, groupID, requesterUserID, activeContract, 0)
	if err != nil {
		return false, fmt.Errorf("validate download allowed %s/%s: %w", groupID, requesterUserID, err)
	}
	return standing.DownloadAllowed, nil
}

// ValidatePeerDownloadAllowed adapts a libp2p PeerID string (from AuthTransport /peerpolis/bt/1.0.0)
// to ValidateDownloadAllowed using ControlBridge's verified DeviceCertificate peer mapping.
func (e *Engine) ValidatePeerDownloadAllowed(ctx context.Context, groupID string, remotePeerID string) (bool, error) {
	if e.control == nil || remotePeerID == "" {
		return true, nil
	}
	userID, ok := e.control.PeerUserID(remotePeerID)
	if !ok {
		// Peer passed SwarmAuthToken but hasn't completed /peerpolis/sync/1.0.0 DeviceCert exchange yet;
		// allow unless group requires STRICT_RATIO.
		c, err := e.repo.GetActiveGroupContract(ctx, groupID)
		if err == nil && c != nil && c.RatioPolicy == pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO {
			return false, nil
		}
		return true, nil
	}
	return e.ValidateDownloadAllowed(ctx, groupID, userID)
}

// HandleGroupEvent reacts immediately to newly persisted GroupEvents (MANIFEST_PUBLISH,
// CHANNEL_RELEASE, AUDIT_REVOCATION) pushed via GossipSub or Merkle-DAG sync.
func (e *Engine) HandleGroupEvent(ctx context.Context, groupID string, ev *pbv1.GroupEvent) {
	if ev == nil || groupID == "" {
		return
	}

	switch ev.EventType {
	case "MANIFEST_PUBLISH":
		var m pbv1.ContentManifest
		if err := proto.Unmarshal(ev.Payload, &m); err != nil || len(m.InfoHashV2) != sha256.Size {
			return
		}
		e.dispatchManifestAsync(groupID, &m, "", m.RequestProactiveSeed)

	case "CHANNEL_RELEASE":
		var rel pbv1.ChannelReleaseEvent
		if err := proto.Unmarshal(ev.Payload, &rel); err != nil || rel.Manifest == nil || len(rel.Manifest.InfoHashV2) != sha256.Size {
			return
		}
		e.dispatchManifestAsync(groupID, rel.Manifest, rel.ChannelId, rel.RequestProactiveSeed || rel.Manifest.RequestProactiveSeed)

	case AuditRevocationEventType:
		var notice auditRevocationPayload
		if err := json.Unmarshal(ev.Payload, &notice); err != nil {
			return
		}
		if notice.GroupID != groupID || notice.TargetUserID == "" {
			return
		}
		if err := e.ledger.ApplyRemoteAuditRevocation(ctx, groupID, notice.TargetUserID, notice.MissedAudits, notice.CreditRevoked); err != nil {
			e.logger.Warn("apply remote audit revocation failed", "group_id", groupID, "user_id", notice.TargetUserID, "err", err)
		}
		if notice.CreditRevoked && notice.InfoHashV2Hex != "" {
			e.markSeederRevoked(groupID, notice.InfoHashV2Hex, notice.TargetUserID)
		}
	}
}

func (e *Engine) dispatchManifestAsync(groupID string, manifest *pbv1.ContentManifest, channelID string, proactiveReq bool) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.wg.Add(1)
	e.mu.Unlock()

	cloned := proto.Clone(manifest).(*pbv1.ContentManifest)
	if proactiveReq {
		cloned.RequestProactiveSeed = true
	}

	go func() {
		defer e.wg.Done()
		if err := e.processManifest(e.ctx, groupID, cloned, channelID); err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Debug("process manifest for pool/backup skipped or failed",
				"group_id", groupID,
				"info_hash", hex.EncodeToString(cloned.InfoHashV2),
				"err", err,
			)
		}
	}()
}

// ReconcileAll executes a full reconciliation pass across all joined groups.
func (e *Engine) ReconcileAll(ctx context.Context) error {
	groups, err := e.repo.ListGroups(ctx)
	if err != nil {
		return fmt.Errorf("contract reconcile: list groups: %w", err)
	}
	var errs []error
	for _, g := range groups {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := e.ReconcileGroup(ctx, g.GroupID); err != nil {
			errs = append(errs, fmt.Errorf("reconcile group %s: %w", g.GroupID, err))
		}
	}
	return errors.Join(errs...)
}

// ReconcileGroup runs all Milestone 4 reconciliation tasks for a single group:
// Tier 0 personal backup, Push-to-Pool catch-up, GB-hours accrual, redundancy healing,
// Proof-of-Storage audits, and pool quota/TTL garbage collection.
func (e *Engine) ReconcileGroup(ctx context.Context, groupID string) error {
	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return err
	}
	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return err
	}

	// 1. Reconcile Tier 0 Self-Backup or multi-user Push-to-Pool catch-up.
	manifests, err := e.repo.ListGroupManifests(ctx, groupID)
	if err != nil {
		return fmt.Errorf("list group manifests: %w", err)
	}
	for _, entry := range manifests {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m := entry.Manifest
		if entry.RequestProactiveSeed && !m.RequestProactiveSeed {
			m = proto.Clone(m).(*pbv1.ContentManifest)
			m.RequestProactiveSeed = true
		}
		if err := e.processManifest(ctx, groupID, m, entry.ChannelID); err != nil && !errors.Is(err, context.Canceled) {
			e.logger.Debug("reconcile manifest skipped", "group_id", groupID, "err", err)
		}
	}

	// 2. Sync live upload activity for LRU / demand tracking and accrue GB-hours for multi-user pools.
	if group.Tier != pbv1.GroupTier_GROUP_TIER_SELF {
		e.syncPoolActivityAndAccrueGBHours(ctx, groupID, activeContract)

		// 3. Proof-of-Storage audit pass (respecting audit_interval_seconds).
		if err := e.RunAuditCycle(ctx, groupID); err != nil {
			e.logger.Warn("audit cycle failed", "group_id", groupID, "err", err)
		}

		// 4. Swarm Redundancy Healer.
		if err := e.RunRedundancyHealCycle(ctx, groupID); err != nil {
			e.logger.Warn("redundancy heal cycle failed", "group_id", groupID, "err", err)
		}

		// 5. Pool Quota & TTL Garbage Collector.
		if _, err := e.EnforcePoolQuotas(ctx, groupID); err != nil {
			e.logger.Warn("enforce pool quotas failed", "group_id", groupID, "err", err)
		}
	}

	return nil
}

// EvaluateProactivePush decides (via contract visibility lock, channel auto-seed, HRW ranking,
// and donated pool capacity) whether the local peer should proactively pull and seed manifest.
func (e *Engine) EvaluateProactivePush(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	channelID string,
) (bool, error) {
	if groupID == "" || manifest == nil || len(manifest.InfoHashV2) != sha256.Size {
		return false, errors.New("evaluate proactive push: group_id and valid manifest are required")
	}

	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return false, fmt.Errorf("evaluate proactive push %s: %w", groupID, err)
	}
	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return false, fmt.Errorf("evaluate proactive push %s: load contract: %w", groupID, err)
	}

	// Always enforce visibility & allow_public_swarm_bridge contract lock first.
	vis := manifest.SwarmVisibility
	if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		vis, err = ResolveSwarmVisibility(group.Tier, activeContract, vis)
		if err != nil {
			return false, fmt.Errorf("evaluate proactive push %s: %w", groupID, err)
		}
	} else if err := ValidateSwarmVisibility(group.Tier, activeContract, vis); err != nil {
		return false, fmt.Errorf("evaluate proactive push %s: %w", groupID, err)
	}

	// Tier 0 (Self-Group) uses dedicated SELF_BACKUP mirroring across same-UserKey devices.
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if e.hasLocalShareMount(ctx, groupID, manifest.InfoHashV2) {
			return false, nil
		}
		if e.hasLocalLease(ctx, groupID, manifest.InfoHashV2) {
			return false, nil
		}
		return bytes.Equal(manifest.OwnerUserKey, e.identity.UserPublicKey()), nil
	}

	// Publisher already seeds in-place; never duplicate into publisher's own group_pool.
	if bytes.Equal(manifest.OwnerUserKey, e.identity.UserPublicKey()) {
		return false, nil
	}
	if e.hasLocalShareMount(ctx, groupID, manifest.InfoHashV2) || e.hasLocalLease(ctx, groupID, manifest.InfoHashV2) {
		return false, nil
	}

	// Check explicit Channel Auto-Seed override (bypasses HRW rank per SPEC.md Section 4.4.2).
	if channelID != "" {
		if chRec, cerr := e.repo.GetChannel(ctx, channelID); cerr == nil && chRec.Subscribed && chRec.AutoSeed {
			if group.LocalPoolCapBytes == 0 || manifest.TotalSizeBytes <= group.LocalPoolCapBytes {
				return true, nil
			}
			return false, nil
		}
	}

	// Standard contract-driven Push-to-Pool gates.
	if !manifest.RequestProactiveSeed {
		return false, nil
	}
	if activeContract == nil || !activeContract.AllowProactivePush || activeContract.ProactiveSeedTarget == 0 {
		return false, nil
	}
	if activeContract.MaxProactivePushBytes > 0 && manifest.TotalSizeBytes > activeContract.MaxProactivePushBytes {
		return false, nil
	}
	if group.LocalPoolCapBytes == 0 || manifest.TotalSizeBytes > group.LocalPoolCapBytes {
		return false, nil
	}

	// Do not accept new proactive leases if our own pool credit is revoked.
	if localRec, rerr := e.repo.GetPeerAccounting(ctx, groupID, e.identity.UserID()); rerr == nil {
		if IsPoolCreditRevoked(localRec.MissedAudits, activeContract) {
			return false, nil
		}
	}

	publisherUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(manifest.OwnerUserKey))
	if err != nil {
		return false, fmt.Errorf("evaluate proactive push %s: derive publisher user_id: %w", groupID, err)
	}

	onlineUsers := []string{e.identity.UserID()}
	if e.control != nil {
		if u, uerr := e.control.OnlineGroupUsers(ctx, groupID); uerr == nil && len(u) > 0 {
			onlineUsers = u
		}
	}

	selected, _ := ShouldLocalPeerProactivelySeed(
		manifest.InfoHashV2,
		e.identity.UserID(),
		publisherUserID,
		onlineUsers,
		int(activeContract.ProactiveSeedTarget),
	)
	return selected, nil
}

func (e *Engine) processManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest, channelID string) error {
	if manifest == nil || len(manifest.InfoHashV2) != sha256.Size {
		return nil
	}
	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return err
	}
	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return err
	}

	// Tier 0 (GROUP_TIER_SELF): automatic personal backup strictly across devices sharing UserKey.
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if !bytes.Equal(manifest.OwnerUserKey, e.identity.UserPublicKey()) {
			return nil
		}
		if err := ValidateSwarmVisibility(group.Tier, activeContract, manifest.SwarmVisibility); err != nil {
			return err
		}
		if e.hasLocalShareMount(ctx, groupID, manifest.InfoHashV2) || e.hasLocalLease(ctx, groupID, manifest.InfoHashV2) {
			return nil
		}
		return e.startPoolSeed(ctx, group, activeContract, manifest, storage.LeaseTypeSelfBackup, "")
	}

	shouldSeed, err := e.EvaluateProactivePush(ctx, groupID, manifest, channelID)
	if err != nil || !shouldSeed {
		return err
	}

	leaseType := storage.LeaseTypeProactivePool
	if channelID != "" {
		if chRec, cerr := e.repo.GetChannel(ctx, channelID); cerr == nil && chRec.Subscribed && chRec.AutoSeed {
			leaseType = storage.LeaseTypeChannelAutoSeed
		}
	}

	return e.startPoolSeed(ctx, group, activeContract, manifest, leaseType, channelID)
}

func (e *Engine) startPoolSeed(
	ctx context.Context,
	group *storage.GroupRecord,
	activeContract *pbv1.GroupContract,
	manifest *pbv1.ContentManifest,
	leaseType int,
	channelID string,
) error {
	if e.swarm == nil {
		return nil
	}

	infoHex := hex.EncodeToString(manifest.InfoHashV2)
	key := group.GroupID + "|" + infoHex

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	if _, busy := e.inFlightPulls[key]; busy {
		e.mu.Unlock()
		return nil
	}
	e.inFlightPulls[key] = struct{}{}
	e.mu.Unlock()

	cleanupInFlight := true
	defer func() {
		if cleanupInFlight {
			e.mu.Lock()
			delete(e.inFlightPulls, key)
			e.mu.Unlock()
		}
	}()

	// Acquire concurrency slot for proactive/channel auto-seed downloads without blocking cancellation.
	select {
	case e.pullSem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-e.ctx.Done():
		return nil
	}
	releaseSemOnErr := true
	defer func() {
		if releaseSemOnErr {
			<-e.pullSem
		}
	}()

	// Enforce visibility invariant before touching Data Plane.
	vis, err := ResolveSwarmVisibility(group.Tier, activeContract, manifest.SwarmVisibility)
	if err != nil {
		return err
	}

	// Make room inside local_pool_cap_bytes before admitting new collective pool items.
	if leaseType != storage.LeaseTypeSelfBackup && leaseType != storage.LeaseTypeUserPin && group.LocalPoolCapBytes > 0 {
		used, serr := e.repo.SumGroupPoolBytes(ctx, group.GroupID)
		if serr == nil && used+manifest.TotalSizeBytes > group.LocalPoolCapBytes {
			_, _ = e.EnforcePoolQuotas(ctx, group.GroupID)
		}
	}

	// destDir is only a hint for copy-mode pool storage. When the whole manifest already lives
	// in the library, the Data Plane seeds it in place and contract code creates no directory.
	destDir := e.poolDestDir(group.GroupID, infoHex, leaseType, vis)
	handle, err := e.swarm.EnsurePoolSwarm(ctx, group.GroupID, manifest, destDir)
	if err != nil {
		return fmt.Errorf("start pool seed %s/%s: %w", group.GroupID, infoHex, err)
	}

	// Persist leases immediately after EnsurePoolSwarm registers the swarm/dedup blob path
	// and before dialing peers or awaiting completion, so SwarmHealth.Complete never outpaces
	// SQLite lease visibility.
	nowUnix := e.clock().UTC().Unix()
	var expiresAt int64
	if leaseType != storage.LeaseTypeSelfBackup && leaseType != storage.LeaseTypeUserPin &&
		activeContract != nil && activeContract.DefaultRetentionSeconds > 0 {
		expiresAt = nowUnix + int64(activeContract.DefaultRetentionSeconds)
	}

	if err := e.recordManifestLeases(ctx, group.GroupID, manifest, vis, leaseType, channelID, destDir, nowUnix, expiresAt); err != nil {
		_ = e.swarm.DropSwarm(ctx, group.GroupID, manifest.InfoHashV2, false)
		return fmt.Errorf("record pool leases %s/%s: %w", group.GroupID, infoHex, err)
	}

	// Re-enforce quota ceiling immediately if inserting this item pushed us over cap.
	if leaseType != storage.LeaseTypeSelfBackup && leaseType != storage.LeaseTypeUserPin && group.LocalPoolCapBytes > 0 {
		_, _ = e.EnforcePoolQuotas(ctx, group.GroupID)
	}

	// Bootstrap known authenticated group peer endpoints (e.g. publisher or observed seeders) so
	// peers that synced via DAG catch-up do not have to wait for a future PrivatePEX broadcast.
	if e.control != nil {
		seenPeerIDs := make(map[string]struct{})
		for _, obs := range e.control.ObservedSeeders(group.GroupID, manifest.InfoHashV2, e.pexSeedTTL) {
			if obs.PeerID == "" {
				continue
			}
			seenPeerIDs[obs.PeerID] = struct{}{}
			_ = e.swarm.AddGroupPeer(ctx, group.GroupID, manifest.InfoHashV2, obs.PeerID, obs.DirectAddrs, true)
		}
		if len(manifest.OwnerUserKey) == ed25519.PublicKeySize {
			if pubUID, derr := ppcrypto.DeriveUserID(ed25519.PublicKey(manifest.OwnerUserKey)); derr == nil {
				for _, pid := range e.control.UserPeerIDs(pubUID) {
					if _, dup := seenPeerIDs[pid]; dup {
						continue
					}
					seenPeerIDs[pid] = struct{}{}
					_ = e.swarm.AddGroupPeer(ctx, group.GroupID, manifest.InfoHashV2, pid, nil, true)
				}
			}
		}
	}

	// Wait for completion asynchronously so WaitComplete triggers seeder PrivatePEX announcement.
	cleanupInFlight = false
	releaseSemOnErr = false
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() { <-e.pullSem }()
		defer func() {
			e.mu.Lock()
			delete(e.inFlightPulls, key)
			e.mu.Unlock()
		}()
		if werr := handle.WaitComplete(e.ctx); werr != nil && !errors.Is(werr, context.Canceled) {
			e.logger.Debug("pool seed download did not complete",
				"group_id", group.GroupID,
				"info_hash", infoHex,
				"lease_type", leaseType,
				"err", werr,
			)
		} else if werr == nil {
			e.logger.Info("pool lease completed and actively seeding",
				"group_id", group.GroupID,
				"info_hash", infoHex,
				"lease_type", leaseType,
			)
		}
	}()

	return nil
}

func (e *Engine) poolDestDir(groupID, infoHex string, leaseType int, vis pbv1.SwarmVisibility) string {
	switch {
	case leaseType == storage.LeaseTypeSelfBackup:
		return filepath.Join(e.poolDir, "self", groupID, infoHex)
	case vis != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
		return filepath.Join(e.poolDir, "public", groupID, infoHex)
	case leaseType == storage.LeaseTypeRedundancyHeal:
		return filepath.Join(e.poolDir, "heal", groupID, infoHex)
	default:
		return filepath.Join(e.poolDir, "proactive", groupID, infoHex)
	}
}

// libraryFileRef is one manifest file already held by the unified library.
type libraryFileRef struct {
	absPath   string
	contentID string
}

// manifestFullyInLibrary reports whether every file of manifest is already present in the
// unified library, resolved by its 32-byte BEP 52 pieces_root. A manifest with no files, with
// any file missing a pieces_root, or with any unresolved file is not fully held: the Data Plane
// can only map read-only library storage when ALL files resolve, so such manifests stay copies.
func (e *Engine) manifestFullyInLibrary(ctx context.Context, manifest *pbv1.ContentManifest) bool {
	_, ok := e.resolveManifestInLibrary(ctx, manifest)
	return ok
}

// resolveManifestInLibrary resolves every manifest file to its absolute library path and
// content identity. It returns ok=false unless the resolver is configured, the manifest has at
// least one file, every file carries a 32-byte pieces_root, and every pieces_root resolves to a
// present library file.
func (e *Engine) resolveManifestInLibrary(ctx context.Context, manifest *pbv1.ContentManifest) ([]libraryFileRef, bool) {
	if e == nil || e.library == nil || manifest == nil || len(manifest.Files) == 0 {
		return nil, false
	}
	refs := make([]libraryFileRef, 0, len(manifest.Files))
	for _, f := range manifest.Files {
		if f == nil || len(f.PiecesRoot) != sha256.Size {
			return nil, false
		}
		absPath, contentID, ok, err := e.library.ResolveByPiecesRoot(ctx, f.PiecesRoot)
		if err != nil || !ok || absPath == "" || contentID == "" {
			return nil, false
		}
		refs = append(refs, libraryFileRef{absPath: absPath, contentID: contentID})
	}
	return refs, true
}

func (e *Engine) recordManifestLeases(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	vis pbv1.SwarmVisibility,
	leaseType int,
	channelID string,
	destDir string,
	nowUnix int64,
	expiresAt int64,
) error {
	// Manifests already fully held by the library are seeded in place: record reference leases
	// that point at the canonical library path and hold a library reference, never copies.
	if refs, ok := e.resolveManifestInLibrary(ctx, manifest); ok {
		return e.recordReferenceLeases(ctx, groupID, manifest, refs, leaseType, channelID, nowUnix, expiresAt)
	}

	if len(manifest.Files) == 0 {
		return e.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       derivePoolLeaseID(groupID, manifest.InfoHashV2, nil, leaseType),
			GroupID:       groupID,
			InfoHashV2:    manifest.InfoHashV2,
			PiecesRoot:    []byte{},
			LeaseType:     leaseType,
			SizeBytes:     manifest.TotalSizeBytes,
			LocalDiskPath: destDir,
			Mode:          storage.LeaseModeCopy,
			CreatedAt:     nowUnix,
			ExpiresAt:     expiresAt,
			LastServedAt:  nowUnix,
			ChannelID:     channelID,
		})
	}

	for _, f := range manifest.Files {
		diskPath := filepath.Join(destDir, filepath.FromSlash(f.RelativePath))
		if vis == pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED && e.swarm != nil && len(f.PiecesRoot) == sha256.Size {
			if blobPath, ok := e.swarm.DedupBlobPath(f.PiecesRoot); ok {
				diskPath = blobPath
			}
		}
		if err := e.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       derivePoolLeaseID(groupID, manifest.InfoHashV2, f.PiecesRoot, leaseType),
			GroupID:       groupID,
			InfoHashV2:    manifest.InfoHashV2,
			PiecesRoot:    f.PiecesRoot,
			LeaseType:     leaseType,
			SizeBytes:     f.SizeBytes,
			LocalDiskPath: diskPath,
			Mode:          storage.LeaseModeCopy,
			CreatedAt:     nowUnix,
			ExpiresAt:     expiresAt,
			LastServedAt:  nowUnix,
			ChannelID:     channelID,
		}); err != nil {
			return err
		}
	}
	return nil
}

// recordReferenceLeases persists one reference lease per manifest file and holds the matching
// library reference. Reference leases never copy bytes and never delete the library file.
func (e *Engine) recordReferenceLeases(
	ctx context.Context,
	groupID string,
	manifest *pbv1.ContentManifest,
	refs []libraryFileRef,
	leaseType int,
	channelID string,
	nowUnix int64,
	expiresAt int64,
) error {
	if e.library == nil {
		return errors.New("record reference leases: library is required")
	}
	for i, f := range manifest.Files {
		ref := refs[i]
		leaseID := derivePoolLeaseID(groupID, manifest.InfoHashV2, f.PiecesRoot, leaseType)
		if err := e.repo.UpsertStorageLease(ctx, storage.StorageLeaseRecord{
			LeaseID:       leaseID,
			GroupID:       groupID,
			InfoHashV2:    manifest.InfoHashV2,
			PiecesRoot:    f.PiecesRoot,
			LeaseType:     leaseType,
			SizeBytes:     f.SizeBytes,
			LocalDiskPath: ref.absPath,
			Mode:          storage.LeaseModeReference,
			ContentID:     ref.contentID,
			CreatedAt:     nowUnix,
			ExpiresAt:     expiresAt,
			LastServedAt:  nowUnix,
			ChannelID:     channelID,
		}); err != nil {
			return err
		}
		if err := e.library.AddRef(ctx, ref.contentID, "lease", leaseID); err != nil {
			return fmt.Errorf("record reference lease %s: add library ref: %w", leaseID, err)
		}
	}
	return nil
}

// RunRedundancyHealCycle inspects active seed counts (SwarmHealth + PrivatePEX, excluding
// audit-revoked peers) and pulls under-replicated items once redundancy_window_hours elapses.
func (e *Engine) RunRedundancyHealCycle(ctx context.Context, groupID string) error {
	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return fmt.Errorf("redundancy heal %s: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return nil
	}

	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if errors.Is(err, storage.ErrNotFound) || activeContract == nil || activeContract.TargetRedundancyFactor == 0 {
		return nil
	}
	if err != nil {
		return fmt.Errorf("redundancy heal %s: load contract: %w", groupID, err)
	}

	manifests, err := e.repo.ListGroupManifests(ctx, groupID)
	if err != nil {
		return fmt.Errorf("redundancy heal %s: list manifests: %w", groupID, err)
	}

	onlineUsers := []string{e.identity.UserID()}
	if e.control != nil {
		if u, uerr := e.control.OnlineGroupUsers(ctx, groupID); uerr == nil && len(u) > 0 {
			onlineUsers = u
		}
	}

	// Build set of globally credit-revoked peers in this group.
	revokedGroupUsers := make(map[string]struct{})
	if acctRows, aerr := e.repo.ListPeerAccounting(ctx, groupID); aerr == nil {
		for _, rec := range acctRows {
			if IsPoolCreditRevoked(rec.MissedAudits, activeContract) {
				revokedGroupUsers[rec.UserID] = struct{}{}
			}
		}
	}

	now := e.clock()
	window := time.Duration(activeContract.RedundancyWindowHours) * time.Hour

	for _, entry := range manifests {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m := entry.Manifest
		if m == nil || len(m.InfoHashV2) != sha256.Size {
			continue
		}
		// Only heal proactively-seeded, channel-released, or already group-pinned content.
		if !entry.RequestProactiveSeed && entry.ChannelID == "" {
			continue
		}

		infoHex := hex.EncodeToString(m.InfoHashV2)
		key := groupID + "|" + infoHex

		healthySeeders := e.healthySeederUsers(ctx, groupID, m.InfoHashV2, revokedGroupUsers)
		if len(healthySeeders) >= int(activeContract.TargetRedundancyFactor) {
			e.mu.Lock()
			delete(e.firstUnderReplicatedAt, key)
			e.mu.Unlock()
			continue
		}

		e.mu.Lock()
		firstSeen, tracked := e.firstUnderReplicatedAt[key]
		if !tracked {
			firstSeen = now
			e.firstUnderReplicatedAt[key] = firstSeen
		}
		e.mu.Unlock()

		if window > 0 && now.Sub(firstSeen) < window {
			continue
		}

		// Grace period elapsed: determine whether local peer is next-in-ring to heal.
		if e.hasLocalShareMount(ctx, groupID, m.InfoHashV2) || e.hasLocalLease(ctx, groupID, m.InfoHashV2) {
			continue
		}
		if _, selfRevoked := revokedGroupUsers[e.identity.UserID()]; selfRevoked {
			continue
		}
		if group.LocalPoolCapBytes == 0 || m.TotalSizeBytes > group.LocalPoolCapBytes {
			continue
		}

		excluded := make(map[string]struct{}, len(healthySeeders)+len(revokedGroupUsers))
		for uid := range healthySeeders {
			excluded[uid] = struct{}{}
		}
		for uid := range revokedGroupUsers {
			excluded[uid] = struct{}{}
		}
		// Exclude any peers explicitly revoked for this specific info_hash.
		e.mu.Lock()
		for uid := range e.revokedSeeders[key] {
			excluded[uid] = struct{}{}
		}
		e.mu.Unlock()

		needed := int(activeContract.TargetRedundancyFactor) - len(healthySeeders)
		selected := SelectHealingCandidates(m.InfoHashV2, onlineUsers, excluded, needed)
		isSelected := false
		for _, uid := range selected {
			if uid == e.identity.UserID() {
				isSelected = true
				break
			}
		}
		if !isSelected {
			continue
		}

		if err := e.startPoolSeed(ctx, group, activeContract, m, storage.LeaseTypeRedundancyHeal, entry.ChannelID); err != nil {
			e.logger.Warn("redundancy heal pull failed",
				"group_id", groupID,
				"info_hash", infoHex,
				"err", err,
			)
		}
	}

	return nil
}

func (e *Engine) healthySeederUsers(
	ctx context.Context,
	groupID string,
	infoHashV2 []byte,
	revokedGroupUsers map[string]struct{},
) map[string]struct{} {
	infoHex := hex.EncodeToString(infoHashV2)
	key := groupID + "|" + infoHex
	healthy := make(map[string]struct{})

	e.mu.Lock()
	itemRevoked := make(map[string]struct{}, len(e.revokedSeeders[key]))
	for uid := range e.revokedSeeders[key] {
		itemRevoked[uid] = struct{}{}
	}
	e.mu.Unlock()

	isRevoked := func(uid string) bool {
		if _, ok := revokedGroupUsers[uid]; ok {
			return true
		}
		_, ok := itemRevoked[uid]
		return ok
	}

	if e.control != nil {
		for _, obs := range e.control.ObservedSeeders(groupID, infoHashV2, e.pexSeedTTL) {
			uid := obs.UserID
			if uid == "" {
				uid = obs.PeerID
			}
			if isRevoked(uid) {
				continue
			}
			healthy[uid] = struct{}{}
		}
	}

	// Count local node if actively seeding and complete (and not locally revoked).
	if e.swarm != nil && !isRevoked(e.identity.UserID()) {
		if st, err := e.swarm.SwarmHealth(ctx, groupID, infoHashV2); err == nil && st.IsSeeding && st.Complete {
			healthy[e.identity.UserID()] = struct{}{}
		}
	}

	return healthy
}

// RunAuditCycle runs a Proof-of-Storage audit pass for groupID if enabled and audit_interval_seconds has elapsed.
func (e *Engine) RunAuditCycle(ctx context.Context, groupID string) error {
	_, err := e.RunAuditCycleWithStats(ctx, groupID, false)
	return err
}

// RunAuditCycleWithStats executes a Proof-of-Storage audit cycle and returns detailed stats.
// When force is true, bypasses the audit_interval_seconds cooldown (used by on-demand CLI/tests).
func (e *Engine) RunAuditCycleWithStats(ctx context.Context, groupID string, force bool) (*AuditCycleStats, error) {
	stats := &AuditCycleStats{GroupID: groupID}

	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return stats, fmt.Errorf("audit cycle %s: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return stats, nil
	}

	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if errors.Is(err, storage.ErrNotFound) || activeContract == nil || !activeContract.EnableStorageAudits {
		return stats, nil
	}
	if err != nil {
		return stats, fmt.Errorf("audit cycle %s: load contract: %w", groupID, err)
	}
	if e.control == nil || e.auditor == nil {
		return stats, nil
	}

	now := e.clock()
	if !force && activeContract.AuditIntervalSeconds > 0 {
		interval := time.Duration(activeContract.AuditIntervalSeconds) * time.Second
		e.mu.Lock()
		last, ok := e.lastAuditAt[groupID]
		e.mu.Unlock()
		if ok && now.Sub(last) < interval {
			return stats, nil
		}
	}

	manifests, err := e.repo.ListGroupManifests(ctx, groupID)
	if err != nil {
		return stats, fmt.Errorf("audit cycle %s: list manifests: %w", groupID, err)
	}

	localUserID := e.identity.UserID()
	for _, entry := range manifests {
		if ctx.Err() != nil {
			return stats, ctx.Err()
		}
		m := entry.Manifest
		if m == nil || len(m.InfoHashV2) != sha256.Size || len(m.Files) == 0 {
			continue
		}

		// Pick the first non-empty file we hold a verified local copy of.
		var (
			auditFile  *pbv1.FileEntry
			blockIndex uint32
			localBlock []byte
		)
		for _, fe := range m.Files {
			if len(fe.PiecesRoot) != sha256.Size || fe.SizeBytes == 0 {
				continue
			}
			numBlocks := uint32((fe.SizeBytes + AuditBlockSize - 1) / AuditBlockSize)
			if numBlocks == 0 {
				continue
			}
			idx := randomBlockIndex(numBlocks)
			blk, rerr := e.ReadLocalBlock(ctx, groupID, fe.PiecesRoot, idx)
			if rerr != nil {
				continue
			}
			auditFile = fe
			blockIndex = idx
			localBlock = blk
			break
		}
		if auditFile == nil {
			continue
		}

		seeders := e.control.ObservedSeeders(groupID, m.InfoHashV2, e.pexSeedTTL)
		for _, obs := range seeders {
			if obs.UserID == "" || obs.UserID == localUserID {
				continue
			}
			targetPeerID, perr := peer.Decode(obs.PeerID)
			if perr != nil {
				continue
			}

			res, cerr := e.auditor.ChallengePeer(
				ctx,
				groupID,
				targetPeerID,
				obs.UserID,
				auditFile.PiecesRoot,
				blockIndex,
				localBlock,
			)
			if cerr != nil {
				e.logger.Debug("audit challenge skipped due to local error", "group_id", groupID, "peer", obs.UserID, "err", cerr)
				continue
			}
			stats.ChallengesSent++

			if res.Passed {
				stats.ChallengesPassed++
				_ = e.ledger.RecordAuditSuccess(ctx, groupID, obs.UserID)
				continue
			}

			stats.ChallengesFailed++
			missed, revoked, rerr := e.ledger.RecordAuditFailure(ctx, groupID, obs.UserID, activeContract.MaxMissedAudits)
			if rerr != nil {
				e.logger.Warn("record audit failure failed", "group_id", groupID, "user_id", obs.UserID, "err", rerr)
				continue
			}

			e.logger.Warn("proof-of-storage audit failed",
				"group_id", groupID,
				"peer_id", obs.PeerID,
				"user_id", obs.UserID,
				"missed_audits", missed,
				"credit_revoked", revoked,
				"reason", res.FailureReason,
			)

			if revoked {
				stats.CreditsRevoked++
				stats.LeasesFlagged++
				infoHex := hex.EncodeToString(m.InfoHashV2)
				e.markSeederRevoked(groupID, infoHex, obs.UserID)

				// Broadcast signed AUDIT_REVOCATION event so eligible group peers exclude the
				// failed seeder and trigger redundancy healing.
				notice := auditRevocationPayload{
					GroupID:       groupID,
					TargetUserID:  obs.UserID,
					InfoHashV2Hex: infoHex,
					PiecesRootHex: hex.EncodeToString(auditFile.PiecesRoot),
					MissedAudits:  missed,
					CreditRevoked: true,
					Timestamp:     now.UTC().Unix(),
				}
				if payload, merr := json.Marshal(notice); merr == nil {
					if _, perr := e.control.PublishEvent(ctx, groupID, AuditRevocationEventType, payload); perr != nil {
						e.logger.Debug("publish audit revocation event failed", "group_id", groupID, "err", perr)
					}
				}
			}
		}
	}

	e.mu.Lock()
	e.lastAuditAt[groupID] = now
	e.mu.Unlock()
	return stats, nil
}

// EnforcePoolQuotas enforces TTL retention (default_retention_seconds / expires_at),
// max_pooled_releases_per_channel, and local_pool_cap_bytes using the group's PoolEvictionPolicy
// (TTL_THEN_LRU, TTL_THEN_OLDEST, or LOWEST_DEMAND), strictly preserving ShareMounts, USER_PIN,
// SELF_BACKUP, and reference-mode leases (which consume no pool disk and seed library files in place).
func (e *Engine) EnforcePoolQuotas(ctx context.Context, groupID string) (uint64, error) {
	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return 0, fmt.Errorf("enforce pool quotas %s: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		return 0, nil
	}

	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return 0, fmt.Errorf("enforce pool quotas %s: load contract: %w", groupID, err)
	}

	leases, err := e.repo.ListStorageLeases(ctx, groupID, -1)
	if err != nil {
		return 0, fmt.Errorf("enforce pool quotas %s: list leases: %w", groupID, err)
	}
	if len(leases) == 0 {
		return 0, nil
	}

	// Build channel release sequence map for accurate max_pooled_releases_per_channel eviction.
	channelSeqByInfoHash := make(map[string]uint64)
	if activeContract != nil && activeContract.MaxPooledReleasesPerChannel > 0 {
		if manifests, merr := e.repo.ListGroupManifests(ctx, groupID); merr == nil {
			for _, ent := range manifests {
				if ent.ChannelID != "" && ent.Manifest != nil {
					channelSeqByInfoHash[hex.EncodeToString(ent.Manifest.InfoHashV2)] = ent.ChannelSequence
				}
			}
		}
	}

	type evictionUnit struct {
		infoHashV2      []byte
		infoHashHex     string
		leases          []storage.StorageLeaseRecord
		totalSize       uint64
		minCreatedAt    int64
		maxLastServedAt int64
		totalServeCount uint64
		expired         bool
		channelID       string
		channelSeq      uint64
	}

	nowUnix := e.clock().UTC().Unix()
	var retentionSec int64
	if activeContract != nil && activeContract.DefaultRetentionSeconds > 0 {
		retentionSec = int64(activeContract.DefaultRetentionSeconds)
	}

	unitsByHash := make(map[string]*evictionUnit)
	protectedHashes := make(map[string]struct{})
	referenceHashes := make(map[string]struct{})

	for _, l := range leases {
		hHex := hex.EncodeToString(l.InfoHashV2)
		// Reference leases seed library files in place: they consume no pool disk and are never
		// evicted for budget. Protect the whole info hash when any reference lease exists.
		if l.Mode == storage.LeaseModeReference {
			referenceHashes[hHex] = struct{}{}
			continue
		}
		// Strictly protect USER_PIN and SELF_BACKUP leases.
		if l.LeaseType == storage.LeaseTypeUserPin || l.LeaseType == storage.LeaseTypeSelfBackup {
			protectedHashes[hHex] = struct{}{}
			continue
		}
		if _, prot := protectedHashes[hHex]; prot {
			continue
		}

		u, ok := unitsByHash[hHex]
		if !ok {
			u = &evictionUnit{
				infoHashV2:      append([]byte(nil), l.InfoHashV2...),
				infoHashHex:     hHex,
				minCreatedAt:    l.CreatedAt,
				maxLastServedAt: l.LastServedAt,
				channelSeq:      channelSeqByInfoHash[hHex],
			}
			unitsByHash[hHex] = u
		}
		u.leases = append(u.leases, l)
		u.totalSize += l.SizeBytes
		u.totalServeCount += l.ServeCount
		if l.CreatedAt < u.minCreatedAt {
			u.minCreatedAt = l.CreatedAt
		}
		if l.LastServedAt > u.maxLastServedAt {
			u.maxLastServedAt = l.LastServedAt
		}
		if l.ChannelID != "" && u.channelID == "" {
			u.channelID = l.ChannelID
		}
		if (l.ExpiresAt > 0 && nowUnix >= l.ExpiresAt) ||
			(retentionSec > 0 && l.CreatedAt > 0 && l.CreatedAt+retentionSec <= nowUnix) {
			u.expired = true
		}
	}
	// If any lease of an info_hash was protected, exclude the whole info_hash from eviction.
	for hHex := range protectedHashes {
		delete(unitsByHash, hHex)
	}
	for hHex := range referenceHashes {
		delete(unitsByHash, hHex)
	}

	var reclaimed uint64
	evictUnit := func(u *evictionUnit) error {
		if err := e.evictPoolUnit(ctx, groupID, u.infoHashV2, u.leases); err != nil {
			return err
		}
		reclaimed += u.totalSize
		delete(unitsByHash, u.infoHashHex)
		return nil
	}

	// Phase 1: Evict TTL-expired collective pool items first.
	var expiredUnits []*evictionUnit
	for _, u := range unitsByHash {
		if u.expired {
			expiredUnits = append(expiredUnits, u)
		}
	}
	sort.Slice(expiredUnits, func(i, j int) bool {
		if expiredUnits[i].minCreatedAt != expiredUnits[j].minCreatedAt {
			return expiredUnits[i].minCreatedAt < expiredUnits[j].minCreatedAt
		}
		return expiredUnits[i].infoHashHex < expiredUnits[j].infoHashHex
	})
	for _, u := range expiredUnits {
		if err := evictUnit(u); err != nil {
			return reclaimed, err
		}
	}

	// Phase 2: Enforce max_pooled_releases_per_channel.
	if activeContract != nil && activeContract.MaxPooledReleasesPerChannel > 0 {
		byChannel := make(map[string][]*evictionUnit)
		for _, u := range unitsByHash {
			if u.channelID != "" {
				byChannel[u.channelID] = append(byChannel[u.channelID], u)
			}
		}
		maxPerChannel := int(activeContract.MaxPooledReleasesPerChannel)
		for _, list := range byChannel {
			if len(list) <= maxPerChannel {
				continue
			}
			// Keep newest maxPerChannel releases (highest sequence_num / created_at).
			sort.Slice(list, func(i, j int) bool {
				if list[i].channelSeq != list[j].channelSeq {
					return list[i].channelSeq > list[j].channelSeq
				}
				if list[i].minCreatedAt != list[j].minCreatedAt {
					return list[i].minCreatedAt > list[j].minCreatedAt
				}
				return list[i].infoHashHex > list[j].infoHashHex
			})
			for _, excess := range list[maxPerChannel:] {
				if err := evictUnit(excess); err != nil {
					return reclaimed, err
				}
			}
		}
	}

	// Phase 3: Enforce local_pool_cap_bytes using active PoolEvictionPolicy.
	if group.LocalPoolCapBytes == 0 {
		return reclaimed, nil
	}

	var (
		remaining []*evictionUnit
		usedBytes uint64
	)
	for _, u := range unitsByHash {
		remaining = append(remaining, u)
		usedBytes += u.totalSize
	}
	if usedBytes <= group.LocalPoolCapBytes {
		return reclaimed, nil
	}

	policy := pbv1.PoolEvictionPolicy_POOL_EVICTION_TTL_THEN_LRU
	if activeContract != nil {
		policy = activeContract.EvictionPolicy
	}

	sort.Slice(remaining, func(i, j int) bool {
		a, b := remaining[i], remaining[j]
		switch policy {
		case pbv1.PoolEvictionPolicy_POOL_EVICTION_TTL_THEN_OLDEST:
			if a.minCreatedAt != b.minCreatedAt {
				return a.minCreatedAt < b.minCreatedAt
			}
		case pbv1.PoolEvictionPolicy_POOL_EVICTION_LOWEST_DEMAND:
			if a.totalServeCount != b.totalServeCount {
				return a.totalServeCount < b.totalServeCount
			}
			if a.maxLastServedAt != b.maxLastServedAt {
				return a.maxLastServedAt < b.maxLastServedAt
			}
			if a.minCreatedAt != b.minCreatedAt {
				return a.minCreatedAt < b.minCreatedAt
			}
		default: // POOL_EVICTION_TTL_THEN_LRU
			if a.maxLastServedAt != b.maxLastServedAt {
				return a.maxLastServedAt < b.maxLastServedAt
			}
			if a.minCreatedAt != b.minCreatedAt {
				return a.minCreatedAt < b.minCreatedAt
			}
		}
		return a.infoHashHex < b.infoHashHex
	})

	for _, u := range remaining {
		if usedBytes <= group.LocalPoolCapBytes {
			break
		}
		if err := evictUnit(u); err != nil {
			return reclaimed, err
		}
		if usedBytes >= u.totalSize {
			usedBytes -= u.totalSize
		} else {
			usedBytes = 0
		}
	}

	return reclaimed, nil
}

func (e *Engine) evictPoolUnit(ctx context.Context, groupID string, infoHashV2 []byte, leases []storage.StorageLeaseRecord) error {
	// Only copy-mode units own pool bytes, so only they may drop swarm data from disk.
	hasCopy := false
	for _, l := range leases {
		if l.Mode != storage.LeaseModeReference {
			hasCopy = true
			break
		}
	}
	if e.swarm != nil {
		if err := e.swarm.DropSwarm(ctx, groupID, infoHashV2, hasCopy); err != nil {
			return fmt.Errorf("evict pool unit %s: drop swarm: %w", groupID, err)
		}
	}

	// Delete the unit's lease rows first so cross-lease pieces_root reference counting below is exact.
	for _, l := range leases {
		if err := e.repo.DeleteStorageLease(ctx, l.LeaseID); err != nil {
			return fmt.Errorf("evict pool unit %s: delete lease %s: %w", groupID, l.LeaseID, err)
		}
	}

	// Reference leases seed an existing library file in place: release only the library ref and
	// the lease row. The library file itself is NEVER deleted by contract eviction.
	for _, l := range leases {
		if l.Mode != storage.LeaseModeReference {
			continue
		}
		if e.library == nil || l.ContentID == "" {
			continue
		}
		if err := e.library.RemoveRef(ctx, l.ContentID, "lease", l.LeaseID); err != nil {
			return fmt.Errorf("evict pool unit %s: remove library ref %s: %w", groupID, l.LeaseID, err)
		}
	}

	// Best-effort cleanup of non-deduped files strictly inside group_pool/ if no other lease references them.
	// Never touch paths outside e.poolDir (strict ShareMount protection).
	if e.poolDir != "" && e.poolDir != "." {
		for _, l := range leases {
			if l.Mode == storage.LeaseModeReference {
				continue
			}
			if l.LocalDiskPath == "" || !isWithinDir(e.poolDir, l.LocalDiskPath) {
				continue
			}
			if len(l.PiecesRoot) > 0 {
				refs, err := e.repo.CountPiecesRootReferences(ctx, l.PiecesRoot)
				if err == nil && refs > 0 {
					continue
				}
			}
			if e.swarm == nil {
				_ = os.Remove(l.LocalDiskPath)
			}
		}
	}
	return nil
}

// GetContractStatus returns a snapshot of the active contract, pool utilization, and peer standings.
func (e *Engine) GetContractStatus(ctx context.Context, groupID string) (*ContractStatusSnapshot, error) {
	group, err := e.repo.GetGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("contract status %s: %w", groupID, err)
	}
	activeContract, err := e.repo.GetActiveGroupContract(ctx, groupID)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return nil, fmt.Errorf("contract status %s: load contract: %w", groupID, err)
	}
	usedBytes, err := e.repo.SumGroupPoolBytes(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("contract status %s: sum pool bytes: %w", groupID, err)
	}
	leases, err := e.repo.ListStorageLeases(ctx, groupID, -1)
	if err != nil {
		return nil, fmt.Errorf("contract status %s: list leases: %w", groupID, err)
	}
	standings, err := e.ledger.ListGroupStandings(ctx, groupID, activeContract)
	if err != nil {
		return nil, fmt.Errorf("contract status %s: list standings: %w", groupID, err)
	}
	return &ContractStatusSnapshot{
		GroupID:           groupID,
		Contract:          activeContract,
		LocalPoolCapBytes: group.LocalPoolCapBytes,
		PoolUsedBytes:     usedBytes,
		LeaseCount:        uint32(len(leases)),
		Standings:         standings,
	}, nil
}

// ReadLocalBlock implements LocalBlockReader for Proof-of-Storage audit responses and challenger verification.
// It ALWAYS reads raw bytes directly from disk (never cached hashes) so deleted or corrupted pool
// files are caught immediately.
func (e *Engine) ReadLocalBlock(ctx context.Context, groupID string, piecesRoot []byte, blockIndex uint32) ([]byte, error) {
	if len(piecesRoot) != sha256.Size {
		return nil, errors.New("read local block: invalid pieces_root length")
	}

	// 1. If this peer holds a storage_lease in groupID for piecesRoot, read strictly from the lease's
	// on-disk path (never falling back to cached state if the leased file was deleted).
	leases, err := e.repo.GetStorageLeasesByPiecesRoot(ctx, groupID, piecesRoot)
	if err != nil {
		return nil, err
	}
	if len(leases) > 0 {
		return readRawBlockFromPath(leases[0].LocalDiskPath, blockIndex)
	}

	// 2. Otherwise check local ShareMounts for groupID (publisher verifying or answering for mounted files).
	mounts, err := e.repo.ListShareMounts(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if len(mounts) > 0 {
		manifests, merr := e.repo.ListGroupManifests(ctx, groupID)
		if merr == nil {
			for _, ent := range manifests {
				if ent.Manifest == nil {
					continue
				}
				var matchedMount *storage.ShareMountRecord
				for i := range mounts {
					if bytes.Equal(mounts[i].InfoHashV2, ent.Manifest.InfoHashV2) {
						matchedMount = &mounts[i]
						break
					}
				}
				if matchedMount == nil {
					continue
				}
				for _, fe := range ent.Manifest.Files {
					if !bytes.Equal(fe.PiecesRoot, piecesRoot) {
						continue
					}
					targetPath := matchedMount.LocalPath
					if ent.Manifest.IsDirectory {
						targetPath = filepath.Join(matchedMount.LocalPath, filepath.FromSlash(fe.RelativePath))
					}
					if blk, rerr := readRawBlockFromPath(targetPath, blockIndex); rerr == nil {
						return blk, nil
					}
				}
			}
		}
	}

	// 3. Final fallback: DedupStore read (e.g. read-only mount registered in DedupStore).
	if e.swarm != nil {
		return e.swarm.ReadDedupBlock(piecesRoot, blockIndex)
	}
	return nil, os.ErrNotExist
}

func (e *Engine) syncPoolActivityAndAccrueGBHours(ctx context.Context, groupID string, activeContract *pbv1.GroupContract) {
	now := e.clock()
	nowUnix := now.UTC().Unix()

	leases, err := e.repo.ListStorageLeases(ctx, groupID, -1)
	if err != nil {
		return
	}

	// Track per-torrent upload deltas to update LRU last_served_at and serve_count.
	seenHashes := make(map[string][]byte)
	var activePoolBytes uint64
	for _, l := range leases {
		if l.LeaseType == storage.LeaseTypeProactivePool ||
			l.LeaseType == storage.LeaseTypeRedundancyHeal ||
			l.LeaseType == storage.LeaseTypeChannelAutoSeed {
			// Reference leases consume no pool disk, so they never charge pool capacity even
			// though their swarm upload activity is still tracked for demand/LRU telemetry.
			if l.Mode != storage.LeaseModeReference {
				activePoolBytes += l.SizeBytes
			}
			seenHashes[hex.EncodeToString(l.InfoHashV2)] = l.InfoHashV2
		}
	}

	if e.swarm != nil {
		for hHex, hBytes := range seenHashes {
			st, serr := e.swarm.SwarmHealth(ctx, groupID, hBytes)
			if serr != nil {
				continue
			}
			key := groupID + "|" + hHex
			e.mu.Lock()
			prevUp := e.lastUploadBytes[key]
			if st.BytesUploaded > prevUp {
				e.lastUploadBytes[key] = st.BytesUploaded
			}
			e.mu.Unlock()

			if st.BytesUploaded > prevUp {
				delta := uint64(st.BytesUploaded - prevUp)
				_ = e.repo.TouchStorageLeaseServed(ctx, groupID, hBytes, nowUnix, 1)
				_ = e.ledger.RecordTransfer(ctx, groupID, e.identity.UserID(), delta, 0)
			}
		}
	}

	// Accrue GB-hours for the local peer's active collective pool bytes over elapsed time.
	e.mu.Lock()
	prevTick, ok := e.lastGBHoursTick[groupID]
	e.lastGBHoursTick[groupID] = now
	e.mu.Unlock()

	if ok && activePoolBytes > 0 {
		elapsed := now.Sub(prevTick)
		if elapsed > 0 {
			_, _ = e.ledger.AccruePoolGBHours(ctx, groupID, e.identity.UserID(), activePoolBytes, elapsed, activeContract)
		}
	}
}

func (e *Engine) restorePersistedLeases(ctx context.Context) {
	if e.swarm == nil {
		return
	}
	leases, err := e.repo.ListStorageLeases(ctx, "", -1)
	if err != nil {
		return
	}
	seen := make(map[string]struct{})
	for _, l := range leases {
		key := l.GroupID + "|" + hex.EncodeToString(l.InfoHashV2)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}

		m, merr := e.repo.GetManifestByInfoHash(ctx, l.GroupID, l.InfoHashV2)
		if merr != nil {
			continue
		}
		destDir := filepath.Dir(l.LocalDiskPath)
		if _, serr := e.swarm.EnsurePoolSwarm(ctx, l.GroupID, m, destDir); serr != nil {
			e.logger.Debug("restore persisted lease swarm skipped", "group_id", l.GroupID, "err", serr)
		}
	}
}

func (e *Engine) hasLocalShareMount(ctx context.Context, groupID string, infoHashV2 []byte) bool {
	mounts, err := e.repo.ListShareMounts(ctx, groupID)
	if err != nil {
		return false
	}
	for _, m := range mounts {
		if bytes.Equal(m.InfoHashV2, infoHashV2) {
			return true
		}
	}
	return false
}

func (e *Engine) hasLocalLease(ctx context.Context, groupID string, infoHashV2 []byte) bool {
	leases, err := e.repo.GetStorageLeasesByInfoHash(ctx, groupID, infoHashV2)
	return err == nil && len(leases) > 0
}

func (e *Engine) markSeederRevoked(groupID, infoHashHex, userID string) {
	key := groupID + "|" + infoHashHex
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.revokedSeeders[key] == nil {
		e.revokedSeeders[key] = make(map[string]struct{})
	}
	e.revokedSeeders[key][userID] = struct{}{}
}

func derivePoolLeaseID(groupID string, infoHashV2, piecesRoot []byte, leaseType int) string {
	h := sha256.New()
	_, _ = h.Write([]byte("pool-lease|"))
	_, _ = h.Write([]byte(groupID))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write(infoHashV2)
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write(piecesRoot)
	var lt [4]byte
	binary.BigEndian.PutUint32(lt[:], uint32(leaseType))
	_, _ = h.Write(lt[:])
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func readRawBlockFromPath(localPath string, blockIndex uint32) ([]byte, error) {
	if localPath == "" {
		return nil, os.ErrNotExist
	}
	f, err := os.Open(localPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	offset := int64(blockIndex) * AuditBlockSize
	if offset < 0 || offset >= st.Size() {
		return nil, fmt.Errorf("block_index %d out of range for size %d", blockIndex, st.Size())
	}
	want := int64(AuditBlockSize)
	if rem := st.Size() - offset; rem < want {
		want = rem
	}
	buf := make([]byte, want)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != want {
		return nil, fmt.Errorf("short block read %d != %d", n, want)
	}
	return buf, nil
}

func randomBlockIndex(numBlocks uint32) uint32 {
	if numBlocks <= 1 {
		return 0
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0
	}
	return binary.BigEndian.Uint32(b[:]) % numBlocks
}

func isWithinDir(root, candidate string) bool {
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(candidate))
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
