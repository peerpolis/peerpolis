package source

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	handshakeTimeout  = 10 * time.Second
	requestTimeout    = 15 * time.Second
	statusWriteLimit  = 5 * time.Second
	ownerReadyWait    = 15 * time.Second
	ownerPollInterval = 250 * time.Millisecond
	retentionSweep    = time.Minute
)

// Config is the daemon-side source policy. Provider/key opt-in lives in the
// client that owns the key; this config only governs the daemon half.
type Config struct {
	Enabled            bool
	Policy             string
	Allowlist          []string
	MaxFileBytes       uint64
	MaxConcurrentFills int
	QueueSize          int
	RequestsPerMinute  int
	MaxRequestsPerDay  int
	DailyBudgetBytes   uint64
	DailyMaxFills      int
	RetentionSeconds   uint64
	MaxCacheBytes      uint64
	FillTimeoutSeconds uint64
	// Milestone 18.3/18.4 signed discovery.
	DiscoverGlobal  bool
	AdvertiseGlobal bool
	DiscoveryGroups []string
	AdvertiseGroups []string
	// Milestone 18.1 lifecycle bounds.
	VerificationGraceSeconds uint64
	HistoryRetentionSeconds  uint64
	HistoryMaxEntries        int
}

// TransferLookup observes the existing Debrid transfer telemetry.
type TransferLookup interface {
	Get(transferID string) *pbv1.TransferStatus
	Snapshot(filter data.TransferFilter) []*pbv1.TransferStatus
}

// Retention keeps a verified source cache seeding past the local-reader TTL.
type Retention interface {
	RetainDebridSource(infoHashHex string, fileIndex int, until time.Time) error
	ReleaseDebridSource(infoHashHex string, fileIndex int)
}

// Deps are the daemon integrations the source service needs.
type Deps struct {
	Host          *control.Host
	Identity      *ppcrypto.Identity
	Transfers     TransferLookup
	Retention     Retention
	ManifestsDir  string
	PublicBTAddrs func() []string
	Logger        *slog.Logger
	Clock         func() time.Time

	// Milestone 18.1: daemon-side file resolution, transfer cancellation and
	// durable lifecycle persistence. All are optional for tests; production
	// wiring provides them.
	MetaInfo      MetaInfoResolver
	CloseTransfer func(ctx context.Context, in data.CloseTransferInput) (*data.CloseTransferResult, error)
	Store         Store
	// Groups derives group-secret-scoped discovery topics (M18.4); nil hides
	// group-scoped discovery.
	Groups GroupTopicProvider

	// Milestone 19.1 owner-side quota dedupe: LibraryFillLookup reports whether the
	// requested file is already canonical library content; SeedFromLibrary re-opens
	// reciprocal public seeding for it without a provider call. Both are optional.
	LibraryFillLookup func(ctx context.Context, infoHashHex string, fileIndex int, metainfo []byte) (contentID string, ok bool)
	SeedFromLibrary   func(ctx context.Context, infoHashHex string, fileIndex int) error
}

// Service coordinates the optional owner-account Debrid source role.
type Service struct {
	cfg    Config
	deps   Deps
	logger *slog.Logger
	clock  func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	sem    chan struct{}

	mu            sync.Mutex
	started       bool
	closed        bool
	fills         map[string]*fillState
	byRequest     map[string]*fillState
	subscribers   map[chan *pbv1.DebridSourceFillEvent]struct{}
	subNotify     chan struct{}
	queued        int
	active        int
	budget        dayBudget
	usage         map[string]*requesterUsage
	requesters    map[string]*requesterState
	retention     map[string]time.Time
	retainedBytes map[string]uint64
	retainedTotal uint64
	store         Store
	discovery     *discoveryManager
}

type dayBudget struct {
	day   string
	bytes uint64
	fills int
}

type requesterUsage struct {
	minuteStart time.Time
	minuteCount int
	day         string
	dayCount    int
}

func newDay(now time.Time) string { return now.UTC().Format("2006-01-02") }

// New constructs the source service. A disabled role is inert: no stream
// handler is registered and every request path returns quickly.
func New(cfg Config, deps Deps) (*Service, error) {
	if deps.Host == nil {
		return nil, errors.New("source: host is required")
	}
	if deps.Identity == nil {
		return nil, errors.New("source: identity is required")
	}
	if deps.Transfers == nil {
		return nil, errors.New("source: transfer lookup is required")
	}
	if deps.Retention == nil {
		return nil, errors.New("source: retention manager is required")
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clock := deps.Clock
	if clock == nil {
		clock = time.Now
	}
	normalizeConfig(&cfg)
	store := deps.Store
	if store == nil {
		store = NewMemoryStore()
	}
	ctx, cancel := context.WithCancel(context.Background())
	svc := &Service{
		cfg:           cfg,
		deps:          deps,
		logger:        logger,
		clock:         clock,
		ctx:           ctx,
		cancel:        cancel,
		sem:           make(chan struct{}, cfg.MaxConcurrentFills),
		fills:         make(map[string]*fillState),
		byRequest:     make(map[string]*fillState),
		subscribers:   make(map[chan *pbv1.DebridSourceFillEvent]struct{}),
		subNotify:     make(chan struct{}, 1),
		usage:         make(map[string]*requesterUsage),
		requesters:    make(map[string]*requesterState),
		retention:     make(map[string]time.Time),
		retainedBytes: make(map[string]uint64),
		store:         store,
	}
	svc.discovery = newDiscoveryManager(svc, cfg)
	return svc, nil
}

func normalizeConfig(cfg *Config) {
	if strings.TrimSpace(cfg.Policy) == "" {
		cfg.Policy = "open"
	}
	cfg.Policy = strings.ToLower(strings.TrimSpace(cfg.Policy))
	if cfg.MaxFileBytes == 0 {
		cfg.MaxFileBytes = 8 * 1024 * 1024 * 1024
	}
	if cfg.MaxConcurrentFills <= 0 {
		cfg.MaxConcurrentFills = 4
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 32
	}
	if cfg.RequestsPerMinute <= 0 {
		cfg.RequestsPerMinute = 2
	}
	if cfg.MaxRequestsPerDay <= 0 {
		cfg.MaxRequestsPerDay = 60
	}
	if cfg.DailyBudgetBytes == 0 {
		cfg.DailyBudgetBytes = 20 * 1024 * 1024 * 1024
	}
	if cfg.DailyMaxFills <= 0 {
		cfg.DailyMaxFills = 50
	}
	if cfg.RetentionSeconds == 0 {
		cfg.RetentionSeconds = 24 * 3600
	}
	if cfg.MaxCacheBytes == 0 {
		cfg.MaxCacheBytes = 20 * 1024 * 1024 * 1024
	}
	if cfg.FillTimeoutSeconds == 0 {
		cfg.FillTimeoutSeconds = 30 * 60
	}
	if cfg.VerificationGraceSeconds == 0 {
		cfg.VerificationGraceSeconds = 5 * 60
	}
	if cfg.HistoryRetentionSeconds == 0 {
		cfg.HistoryRetentionSeconds = 7 * 24 * 3600
	}
	if cfg.HistoryMaxEntries <= 0 {
		cfg.HistoryMaxEntries = 2000
	}
	for i := range cfg.Allowlist {
		cfg.Allowlist[i] = strings.ToLower(strings.TrimSpace(cfg.Allowlist[i]))
	}
}

// Start registers the control stream handler when the role is enabled.
func (s *Service) Start() {
	s.mu.Lock()
	if s.started || s.closed {
		s.mu.Unlock()
		return
	}
	s.started = true
	enabled := s.cfg.Enabled
	s.mu.Unlock()
	// Milestone 18.1: crash recovery. Any non-terminal request/fill from a
	// previous process is marked INTERRUPTED; nothing resumes and no provider
	// spend is attempted. This runs even when the owner role is disabled because
	// requester history must stay truthful.
	if err := s.recoverInterrupted(s.ctx); err != nil {
		s.logger.Warn("debrid source restart recovery failed", "err", err)
	}
	s.discovery.start(s.ctx)
	if !enabled {
		return
	}
	s.deps.Host.Raw().SetStreamHandler(ProtocolID, s.handleStream)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(retentionSweep)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case now := <-ticker.C:
				s.sweepRetention(now)
			}
		}
	}()
	s.logger.Info("debrid source role enabled", "policy", s.cfg.Policy)
}

// Close unregisters the handler and cancels all sessions.
func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	s.cancel()
	if s.discovery != nil {
		s.discovery.stop()
	}
	s.deps.Host.Raw().RemoveStreamHandler(ProtocolID)
	s.mu.Lock()
	for _, f := range s.fills {
		f.closeSessions()
	}
	for _, r := range s.requesters {
		r.close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

// Enabled reports whether the role is configured on.
func (s *Service) Enabled() bool { return s.cfg.Enabled }

// PublicConfig returns a copy of the running [source] configuration. The role
// reads its policy at start; changes require a daemon restart.
func (s *Service) PublicConfig() Config {
	if s == nil {
		return Config{}
	}
	cfg := s.cfg
	cfg.Allowlist = append([]string(nil), s.cfg.Allowlist...)
	return cfg
}

// WatchFills streams owner-side fill events to the local client. The client is
// expected to mint the provider link with its own account and call
// OpenDebridPublicStream; completion is observed through the transfer tracker.
func (s *Service) WatchFills(ctx context.Context) (<-chan *pbv1.DebridSourceFillEvent, error) {
	if !s.cfg.Enabled {
		return nil, errSourceDisabledErr
	}
	ch := make(chan *pbv1.DebridSourceFillEvent, 16)
	s.mu.Lock()
	s.subscribers[ch] = struct{}{}
	s.mu.Unlock()
	s.signalSubscriber()
	go func() {
		<-ctx.Done()
		s.mu.Lock()
		if _, ok := s.subscribers[ch]; ok {
			delete(s.subscribers, ch)
			close(ch)
		}
		s.mu.Unlock()
	}()
	return ch, nil
}

// ReportFill lets the owner's client decline or fail a fill. Success is
// inferred from ObserveTransferOpened plus transfer telemetry; accepted=true is
// therefore a no-op acknowledgement.
func (s *Service) ReportFill(requestID string, accepted bool, reason string) error {
	if !s.cfg.Enabled {
		return errSourceDisabledErr
	}
	s.mu.Lock()
	f := s.byRequest[strings.TrimSpace(requestID)]
	s.mu.Unlock()
	if f == nil {
		return errSourceNotFoundErr
	}
	if accepted {
		return nil
	}
	f.decline(sanitizeReason(reason))
	return nil
}

// ObserveTransferOpened links a successful OpenDebridPublicStream call to a
// pending source fill and starts transfer monitoring.
func (s *Service) ObserveTransferOpened(infoHash string, fileIndex int, transferID string) bool {
	hash, err := NormalizeInfoHash(infoHash)
	if err != nil {
		return false
	}
	key := fillKey(hash, int32(fileIndex))
	now := s.clock().UTC()
	s.mu.Lock()
	s.resetBudgetLocked(now)
	f := s.fills[key]
	if f != nil && !f.counted {
		f.counted = true
		s.budget.fills++
	}
	s.mu.Unlock()
	if f == nil {
		return false
	}
	observed := f.observe(transferID)
	if observed {
		s.updateFillStatus(f, stateFetching, f.snapshotBytes(), "")
	}
	return observed
}

// Info reports owner-role counters for diagnostics/UI.
func (s *Service) Info() *pbv1.GetDebridSourceInfoResponse {
	now := s.clock().UTC()
	s.mu.Lock()
	s.resetBudgetLocked(now)
	resp := &pbv1.GetDebridSourceInfoResponse{
		Enabled:           s.cfg.Enabled,
		Policy:            s.policyLabelLocked(),
		ActiveFills:       uint32(s.active),
		QueuedRequests:    uint32(s.queued),
		BytesFetchedToday: s.budget.bytes,
		BudgetBytesToday:  s.cfg.DailyBudgetBytes,
		FillsToday:        uint32(s.budget.fills),
		MaxFillsToday:     uint32(s.cfg.DailyMaxFills),
		CacheBytes:        s.retainedTotal,
		CacheMaxBytes:     s.cfg.MaxCacheBytes,
	}
	s.mu.Unlock()
	return resp
}

func (s *Service) policyLabelLocked() string {
	if !s.cfg.Enabled {
		return "off"
	}
	return s.cfg.Policy
}

func (s *Service) resetBudgetLocked(now time.Time) {
	day := newDay(now)
	if s.budget.day != day {
		s.budget = dayBudget{day: day}
	}
}

func (s *Service) allowlistedLocked(userID string) bool {
	if s.cfg.Policy != "allowlist" {
		return true
	}
	userID = strings.ToLower(strings.TrimSpace(userID))
	for _, id := range s.cfg.Allowlist {
		if id == userID {
			return true
		}
	}
	return false
}

func (s *Service) checkRequesterUsageLocked(now time.Time, userID string) error {
	if s.cfg.MaxRequestsPerDay <= 0 && s.cfg.RequestsPerMinute <= 0 {
		return nil
	}
	usage := s.usage[userID]
	if usage == nil {
		usage = &requesterUsage{}
		s.usage[userID] = usage
	}
	if usage.day != newDay(now) {
		usage.day = newDay(now)
		usage.dayCount = 0
	}
	if now.Sub(usage.minuteStart) >= time.Minute {
		usage.minuteStart = now
		usage.minuteCount = 0
	}
	if s.cfg.MaxRequestsPerDay > 0 && usage.dayCount >= s.cfg.MaxRequestsPerDay {
		return errSourceQuotaErr
	}
	if s.cfg.RequestsPerMinute > 0 && usage.minuteCount >= s.cfg.RequestsPerMinute {
		return errSourceQuotaErr
	}
	return nil
}

func (s *Service) recordRequesterUsageLocked(now time.Time, userID string) {
	usage := s.usage[userID]
	if usage == nil {
		usage = &requesterUsage{}
		s.usage[userID] = usage
	}
	if usage.day != newDay(now) {
		usage.day = newDay(now)
		usage.dayCount = 0
	}
	if now.Sub(usage.minuteStart) >= time.Minute {
		usage.minuteStart = now
		usage.minuteCount = 0
	}
	usage.dayCount++
	usage.minuteCount++
}

func (s *Service) sweepRetention(now time.Time) {
	s.mu.Lock()
	expired := make([]*fillState, 0)
	retained := make([]*fillState, 0)
	for key, until := range s.retention {
		if !now.Before(until) {
			delete(s.retention, key)
			if f := s.fills[key]; f != nil {
				expired = append(expired, f)
			}
			continue
		}
		if f := s.fills[key]; f != nil {
			retained = append(retained, f)
		}
	}
	s.mu.Unlock()
	for _, f := range expired {
		s.finishFill(f, stateExpired, "", 0)
	}
	// Core M18.2: post-verification heartbeat. Retained fills re-announce their
	// wire state (SEEDING for capable requesters) so a requester that lost a
	// status frame does not fall back to a local timeout.
	for _, f := range retained {
		s.pushStatus(f)
	}
}

func (s *Service) signalSubscriber() {
	select {
	case s.subNotify <- struct{}{}:
	default:
	}
}

func (s *Service) hasSubscribers() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subscribers) > 0
}

func (s *Service) dispatchFill(f *fillState) bool {
	f.mu.Lock()
	ev := &pbv1.DebridSourceFillEvent{
		RequestId:       f.requestID,
		RequesterUserId: f.requesterUserID,
		RequesterPeerId: f.requesterPeerID,
		InfoHash:        f.infoHash,
		FileIndex:       f.fileIndex,
		ExpectedSize:    f.expectedSize,
		Metainfo:        append([]byte(nil), f.metainfo...),
		CreatedAtMs:     f.createdAt.UnixMilli(),
		ExpiresAtMs:     f.createdAt.Add(time.Duration(s.cfg.FillTimeoutSeconds) * time.Second).UnixMilli(),
		FilePath:        f.filePath,
		FileSize:        f.fileSize,
		MimeType:        f.mimeType,
		MetadataSource:  f.metadataSource,
		Files:           append([]*pbv1.DebridSourceFile(nil), f.files...),
		FilesTruncated:  f.filesTruncated,
	}
	f.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	delivered := false
	for ch := range s.subscribers {
		select {
		case ch <- ev:
			delivered = true
		default:
		}
	}
	return delivered
}

func (s *Service) requesterUserID(cert *pbv1.DeviceCertificate) (string, error) {
	if len(cert.GetUserPubKey()) != ed25519.PublicKeySize {
		return "", errors.New("source: invalid certificate user key")
	}
	return ppcrypto.DeriveUserID(ed25519.PublicKey(cert.GetUserPubKey()))
}

func (s *Service) publicPeerAddrs() []string {
	if s.deps.PublicBTAddrs == nil {
		return nil
	}
	return append([]string(nil), s.deps.PublicBTAddrs()...)
}

func randomToken(n int) ([]byte, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func randomID() string {
	buf, err := randomToken(16)
	if err != nil {
		return hex.EncodeToString([]byte(fmt.Sprintf("%d", time.Now().UnixNano())))
	}
	return hex.EncodeToString(buf)
}
