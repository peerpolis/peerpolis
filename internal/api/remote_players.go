package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/time/rate"
)

// Core M38 (daemon half of UI M70): the remote player registry.
//
// A connected desktop client registers its local player over one bidirectional
// gRPC stream (AttachRemotePlayer). The registry keeps presence, the consent
// grants announced by the client, a single-controller lease, a bounded expiring
// offline queue and idempotency records. None of it is persisted: a daemon
// restart loses the queue, which is the strongest guarantee that a stale
// command never fires later.
const (
	remotePlayerProtocolVersion = 1

	remoteMaxPlayers       = 32
	remoteMaxDeviceIDLen   = 128
	remoteMaxNameLen       = 64
	remoteMaxVersionLen    = 64
	remoteMaxTitleBytes    = 256
	remoteMaxPositionMS    = int64(86_400_000)
	remoteHeartbeatEvery   = 5 * time.Second
	remotePlayerOfflineGap = 3 * remoteHeartbeatEvery
	remotePlayerTombstone  = 10 * time.Minute

	remoteMaxConsents         = 16
	remoteConsentTTL          = 60 * time.Second
	remoteConsentDenyCoolDown = 10 * time.Minute
	remoteConsentAskGap       = 60 * time.Second
	remoteMaxPendingConsents  = 5

	remoteLeaseTTL      = 20 * time.Second
	remoteOwnerCooldown = 20 * time.Second

	remoteMaxQueue      = 8
	remoteQueueTTL      = 60 * time.Second
	remoteMaxCommandTTL = 60 * time.Second
	remoteDefaultCmdTTL = 10 * time.Second

	remoteMaxCommandIDs   = 64
	remoteCommandIDTTL    = 5 * time.Minute
	remoteMaxInstances    = 8
	remoteInstanceTTL     = 10 * time.Minute
	remoteAckTimeout      = 2500 * time.Millisecond
	remoteSubmitWait      = 1500 * time.Millisecond
	remoteCommandBudget   = 5
	remoteCommandBurst    = 10
	remoteMaxCommandBytes = 1024
	remoteMaxClientIDLen  = 64
)

// remotePlayerAPIError carries the HTTP status and the JSON error code for one
// refused player operation.
type remotePlayerAPIError struct {
	status  int
	code    string
	message string
}

func (e *remotePlayerAPIError) Error() string { return e.message }

func newPlayerErr(status int, code, message string) *remotePlayerAPIError {
	return &remotePlayerAPIError{status: status, code: code, message: message}
}

var (
	errPlayerNotFound = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusNotFound, "not_found", "player not found")
	}
	errPlayerOffline = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "player_offline", "player is offline")
	}
	errConsentRequired = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusForbidden, "consent_required", "this controller has not been allowed on this player")
	}
	errScopeDenied = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusForbidden, "scope_denied", "the controller was not granted this scope")
	}
	errLeaseHeld = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "lease_held", "another controller holds this player")
	}
	errOwnerCooldown = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "owner_cooldown", "the player is being used locally")
	}
	errQueueFull = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "queue_full", "too many queued commands")
	}
	errCommandInFlight = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "command_in_flight", "another command is awaiting a result")
	}
	errUnsupported = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusConflict, "unsupported_action", "the player does not support this action")
	}
	errPlayerLimit = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusTooManyRequests, "player_limit", "too many players are registered")
	}
	errConsentRateLimit = func() *remotePlayerAPIError {
		return newPlayerErr(http.StatusTooManyRequests, "rate_limited", "consent requests are rate limited")
	}
)

// remoteAuditEvent is one audit row produced by the registry and written by the
// caller (outside the registry lock).
type remoteAuditEvent struct {
	tokenID string
	action  string
	target  string
	result  string
}

// RemotePlayerStatus is the bounded registry snapshot exposed in the console
// status, diagnostics and metrics.
type RemotePlayerStatus struct {
	PlayersOnline      uint32
	CommandsTotal      uint64
	CommandsRejected   uint64
	CommandsExpired    uint64
	QueueDepthTotal    uint32
	ConsentGrantsTotal uint32
}

// remoteGrant is one controller consent announced by the player.
type remoteGrant struct {
	tokenID   string
	scopes    map[string]bool
	grantedAt time.Time
	expiresAt time.Time // zero = never
}

func (g *remoteGrant) allows(scope string, now time.Time) bool {
	if g == nil {
		return false
	}
	if !g.expiresAt.IsZero() && !now.Before(g.expiresAt) {
		return false
	}
	return g.scopes[scope]
}

// remoteLease is the single-controller lease for one player.
type remoteLease struct {
	tokenID string
	label   string
	expires time.Time
}

// remotePendingCommand is the one command currently awaiting an ack.
type remotePendingCommand struct {
	commandID string
	tokenID   string
	done      chan struct{}
	result    remoteCommandResult
	timer     *time.Timer
}

// remoteCommandRecord is a bounded idempotency/result record.
type remoteCommandRecord struct {
	tokenID   string
	status    string
	errorCode string
	state     *pbv1.RemotePlayerState
	queuedAt  time.Time
	expiresAt time.Time
	recorded  time.Time
}

// remoteQueuedCommand is one offline command waiting for a reconnect.
type remoteQueuedCommand struct {
	command   *pbv1.RemotePlayerCommand
	expiresAt time.Time
}

// remoteInstance tracks one browser page's monotonic sequence.
type remoteInstance struct {
	seq      uint64
	lastSeen time.Time
}

// remotePlayer is one registered player session.
type remotePlayer struct {
	id           string
	deviceID     string
	name         string
	version      string
	capabilities map[string]bool
	online       bool
	lastSeen     time.Time
	offlineCause string
	session      uint64

	directives chan *pbv1.RemotePlayerDirective
	done       chan struct{}
	doneClosed bool

	state    *pbv1.RemotePlayerState
	consents map[string]*remoteGrant

	pending      *remotePendingCommand
	lease        *remoteLease
	ownerFreeAt  time.Time
	queue        []*remoteQueuedCommand
	queueTokenID string
	recent       map[string]*remoteCommandRecord
	recentOrder  []string
	clientIDs    map[string]*remoteClientCommand
	instances    map[string]*remoteInstance
	limiter      *rate.Limiter

	lastConsentAsk map[string]time.Time
	consentDenied  map[string]time.Time
	pendingAsks    map[string]*remoteConsentAsk
}

// remoteConsentAsk is one outstanding consent prompt.
type remoteConsentAsk struct {
	tokenID   string
	scopes    []string
	expiresAt time.Time
}

// remoteClientCommand maps a caller idempotency key to the daemon command id.
type remoteClientCommand struct {
	commandID string
	recorded  time.Time
}

// remoteCommandRequest is one validated command submission.
type remoteCommandRequest struct {
	PlayerID         string
	TokenID          string
	ControllerLabel  string
	ClientIP         string
	Action           string
	PositionMS       int64
	Volume           uint32
	HasPosition      bool
	HasVolume        bool
	TTLMS            int64
	ClientInstanceID string
	Seq              uint64
	HasSeq           bool
	ClientCommandID  string
}

// remoteCommandResult is the console-facing outcome of one submission.
type remoteCommandResult struct {
	CommandID   string
	Status      string // applied | rejected | queued | pending | duplicate | expired | timeout | superseded
	ErrorCode   string
	Duplicate   bool
	Queued      bool
	ExpiresAtMS int64
	State       *pbv1.RemotePlayerState
}

// RemotePlayerRegistry owns every connected player and the controller state
// around them. All access goes through the mutex; stream sends are buffered and
// never block the registry.
type RemotePlayerRegistry struct {
	mu     sync.Mutex
	clock  func() time.Time
	logger *slog.Logger

	players     map[string]*remotePlayer
	nextSession uint64

	audit func(ctx context.Context, tokenID, action, target, result string)

	commandsTotal    atomic.Uint64
	commandsRejected atomic.Uint64
	commandsExpired  atomic.Uint64

	// ackTimeoutOverride is a test seam; zero means remoteAckTimeout.
	ackTimeoutOverride time.Duration

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewRemotePlayerRegistry builds an empty registry and starts the tombstone
// sweeper. Call Close on shutdown or in tests.
func NewRemotePlayerRegistry(clock func() time.Time, logger *slog.Logger) *RemotePlayerRegistry {
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	r := &RemotePlayerRegistry{
		clock:   clock,
		logger:  logger,
		players: make(map[string]*remotePlayer, 8),
		stopCh:  make(chan struct{}),
	}
	r.wg.Add(1)
	go r.sweepLoop()
	return r
}

// SetAudit installs the audit recorder (wired to the M35 token service).
func (r *RemotePlayerRegistry) SetAudit(fn func(ctx context.Context, tokenID, action, target, result string)) {
	r.mu.Lock()
	r.audit = fn
	r.mu.Unlock()
}

// Close stops the sweeper. It is safe to call more than once.
func (r *RemotePlayerRegistry) Close() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
		r.wg.Wait()
	})
}

func (r *RemotePlayerRegistry) sweepLoop() {
	defer r.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.sweep()
		}
	}
}

// sweep marks frozen players offline and drops expired tombstones.
func (r *RemotePlayerRegistry) sweep() {
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, p := range r.players {
		if p.online && now.Sub(p.lastSeen) > remotePlayerOfflineGap {
			r.markOfflineLocked(p, "heartbeat_timeout")
		}
		if !p.online && now.Sub(p.lastSeen) > remotePlayerTombstone {
			delete(r.players, id)
		}
	}
}

// emitAudit writes the collected audit rows. It never runs under the lock.
func (r *RemotePlayerRegistry) emitAudit(events []remoteAuditEvent) {
	if len(events) == 0 {
		return
	}
	r.mu.Lock()
	fn := r.audit
	r.mu.Unlock()
	if fn == nil {
		return
	}
	for _, ev := range events {
		fn(context.Background(), ev.tokenID, ev.action, ev.target, ev.result)
	}
}

// Status returns the bounded counters used by status, diagnostics and metrics.
func (r *RemotePlayerRegistry) Status() RemotePlayerStatus {
	if r == nil {
		return RemotePlayerStatus{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var st RemotePlayerStatus
	for _, p := range r.players {
		if p.online {
			st.PlayersOnline++
		}
		st.QueueDepthTotal += uint32(len(p.queue))
		st.ConsentGrantsTotal += uint32(len(p.consents))
	}
	st.CommandsTotal = r.commandsTotal.Load()
	st.CommandsRejected = r.commandsRejected.Load()
	st.CommandsExpired = r.commandsExpired.Load()
	return st
}

// ListInfos is the token-less presence projection used by ListRemotePlayers.
func (r *RemotePlayerRegistry) ListInfos() []*pbv1.RemotePlayerInfo {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*pbv1.RemotePlayerInfo, 0, len(r.players))
	for _, p := range r.players {
		caps := make([]string, 0, len(p.capabilities))
		for c := range p.capabilities {
			caps = append(caps, c)
		}
		sort.Strings(caps)
		out = append(out, &pbv1.RemotePlayerInfo{
			PlayerId:     p.id,
			DeviceName:   p.name,
			AppVersion:   p.version,
			Online:       p.online,
			LastSeenMs:   p.lastSeen.UnixMilli(),
			Capabilities: caps,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].GetPlayerId() < out[j].GetPlayerId() })
	return out
}

// remotePlayerView is the console JSON projection for one calling token.
type remotePlayerView struct {
	PlayerID      string            `json:"player_id"`
	DeviceName    string            `json:"device_name"`
	AppVersion    string            `json:"app_version"`
	Online        bool              `json:"online"`
	LastSeenMS    int64             `json:"last_seen_ms"`
	OfflineReason string            `json:"offline_reason,omitempty"`
	Capabilities  []string          `json:"capabilities"`
	State         *remoteStateView  `json:"state,omitempty"`
	Consent       remoteConsentView `json:"consent"`
	Lease         *remoteLeaseView  `json:"lease"`
	OwnerActive   bool              `json:"owner_active"`
	OwnerFreeMS   int64             `json:"owner_cooldown_until_ms"`
	Queue         remoteQueueView   `json:"queue"`
}

type remoteStateView struct {
	Playing    bool   `json:"playing"`
	Title      string `json:"title,omitempty"`
	Artist     string `json:"artist,omitempty"`
	PositionMS int64  `json:"position_ms"`
	DurationMS int64  `json:"duration_ms"`
	Volume     uint32 `json:"volume"`
	Revision   uint64 `json:"revision"`
	AsOfMS     int64  `json:"as_of_ms"`
}

type remoteConsentView struct {
	Granted        bool     `json:"granted"`
	Scopes         []string `json:"scopes"`
	GrantedAtMS    int64    `json:"granted_at_ms"`
	ExpiresAtMS    int64    `json:"expires_at_ms"`
	Pending        bool     `json:"pending"`
	PendingRequest string   `json:"pending_request_id,omitempty"`
	DeniedUntilMS  int64    `json:"denied_until_ms"`
}

type remoteLeaseView struct {
	Holder      string `json:"holder"` // "you" | "other" | ""
	HolderLabel string `json:"holder_label"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
}

type remoteQueueView struct {
	Depth int               `json:"depth"`
	Items []remoteQueueItem `json:"items"`
}

type remoteQueueItem struct {
	CommandID   string `json:"command_id"`
	Action      string `json:"action"`
	ExpiresAtMS int64  `json:"expires_at_ms"`
	Status      string `json:"status"`
}

// ListForToken returns every registered player projected for one controller.
func (r *RemotePlayerRegistry) ListForToken(tokenID string) []remotePlayerView {
	if r == nil {
		return []remotePlayerView{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock()
	out := make([]remotePlayerView, 0, len(r.players))
	ids := make([]string, 0, len(r.players))
	for id := range r.players {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		out = append(out, r.viewLocked(r.players[id], tokenID, now))
	}
	return out
}

// GetForToken returns one player projection.
func (r *RemotePlayerRegistry) GetForToken(tokenID, playerID string) (remotePlayerView, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.players[playerID]
	if p == nil {
		return remotePlayerView{}, errPlayerNotFound()
	}
	return r.viewLocked(p, tokenID, r.clock()), nil
}

func (r *RemotePlayerRegistry) viewLocked(p *remotePlayer, tokenID string, now time.Time) remotePlayerView {
	caps := make([]string, 0, len(p.capabilities))
	for c := range p.capabilities {
		caps = append(caps, c)
	}
	sort.Strings(caps)
	v := remotePlayerView{
		PlayerID:      p.id,
		DeviceName:    p.name,
		AppVersion:    p.version,
		Online:        p.online,
		LastSeenMS:    p.lastSeen.UnixMilli(),
		OfflineReason: p.offlineCause,
		Capabilities:  caps,
		State:         stateView(p.state),
		OwnerActive:   !p.leaseActiveLocked(now) && now.Before(p.ownerFreeAt),
		OwnerFreeMS:   unixMS(p.ownerFreeAt),
		Queue:         remoteQueueView{Depth: len(p.queue), Items: []remoteQueueItem{}},
	}
	if g := p.consents[tokenID]; g != nil && g.allows("transport", now) {
		scopes := make([]string, 0, 2)
		if g.scopes["transport"] {
			scopes = append(scopes, "transport")
		}
		if g.allows("volume", now) {
			scopes = append(scopes, "volume")
		}
		v.Consent = remoteConsentView{
			Granted:     true,
			Scopes:      scopes,
			GrantedAtMS: g.grantedAt.UnixMilli(),
			ExpiresAtMS: unixMS(g.expiresAt),
		}
	}
	if at, ok := p.lastConsentAsk[tokenID]; ok && now.Sub(at) < remoteConsentTTL {
		v.Consent.Pending = true
	}
	for _, ask := range p.pendingAsks {
		if ask.tokenID == tokenID && now.Before(ask.expiresAt) {
			v.Consent.Pending = true
			v.Consent.PendingRequest = askID(p, tokenID)
		}
	}
	if deny, ok := p.consentDenied[tokenID]; ok && now.Before(deny) {
		v.Consent.DeniedUntilMS = deny.UnixMilli()
	}
	if p.leaseActiveLocked(now) {
		holder := "other"
		if p.lease.tokenID == tokenID {
			holder = "you"
		}
		v.Lease = &remoteLeaseView{Holder: holder, HolderLabel: p.lease.label, ExpiresAtMS: p.lease.expires.UnixMilli()}
	}
	for _, q := range p.queue {
		status := "queued"
		if rec := p.recent[q.command.GetCommandId()]; rec != nil {
			status = rec.status
		}
		v.Queue.Items = append(v.Queue.Items, remoteQueueItem{
			CommandID:   q.command.GetCommandId(),
			Action:      q.command.GetAction(),
			ExpiresAtMS: q.expiresAt.UnixMilli(),
			Status:      status,
		})
	}
	return v
}

// askID is only used for display; the real id lives in pendingAsks. It returns
// the request id whose token matches, or an empty string.
func askID(p *remotePlayer, tokenID string) string {
	ids := make([]string, 0, len(p.pendingAsks))
	for id, ask := range p.pendingAsks {
		if ask.tokenID == tokenID {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Strings(ids)
	return ids[0]
}

func stateView(st *pbv1.RemotePlayerState) *remoteStateView {
	if st == nil {
		return nil
	}
	return &remoteStateView{
		Playing:    st.GetPlaying(),
		Title:      st.GetTitle(),
		Artist:     st.GetArtist(),
		PositionMS: st.GetPositionMs(),
		DurationMS: st.GetDurationMs(),
		Volume:     st.GetVolume(),
		Revision:   st.GetRevision(),
		AsOfMS:     st.GetAsOfMs(),
	}
}

func unixMS(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func (p *remotePlayer) leaseActiveLocked(now time.Time) bool {
	return p.lease != nil && now.Before(p.lease.expires)
}

// ---------------------------------------------------------------------------
// Command validation
// ---------------------------------------------------------------------------

var remoteKnownActions = map[string]string{
	"play":       "transport",
	"pause":      "transport",
	"play_pause": "transport",
	"next":       "transport",
	"prev":       "transport",
	"seek":       "transport",
	"set_volume": "volume",
}

func remoteQueueable(action string) bool {
	return action == "pause" || action == "set_volume"
}

func remoteValidAction(action string) bool {
	_, ok := remoteKnownActions[action]
	return ok
}

// validateCommand checks the action/argument contract and clamps the TTL.
func validateCommand(req *remoteCommandRequest) *remotePlayerAPIError {
	if !remoteValidAction(req.Action) {
		return newPlayerErr(http.StatusBadRequest, "invalid_action", "unknown action")
	}
	switch req.Action {
	case "seek":
		if !req.HasPosition || req.PositionMS < 0 || req.PositionMS > remoteMaxPositionMS {
			return newPlayerErr(http.StatusBadRequest, "invalid_argument", "seek requires position_ms in 0..86400000")
		}
	case "set_volume":
		if !req.HasVolume || req.Volume > 100 {
			return newPlayerErr(http.StatusBadRequest, "invalid_argument", "set_volume requires volume in 0..100")
		}
	}
	if req.TTLMS < 0 {
		return newPlayerErr(http.StatusBadRequest, "invalid_argument", "ttl_ms must not be negative")
	}
	if req.TTLMS == 0 {
		req.TTLMS = int64(remoteDefaultCmdTTL / time.Millisecond)
	}
	if max := int64(remoteMaxCommandTTL / time.Millisecond); req.TTLMS > max {
		req.TTLMS = max
	}
	if req.ClientCommandID != "" && len(req.ClientCommandID) > remoteMaxClientIDLen {
		return newPlayerErr(http.StatusBadRequest, "invalid_argument", "client_command_id is too long")
	}
	if req.ClientInstanceID != "" {
		if !validClientInstanceID(req.ClientInstanceID) {
			return newPlayerErr(http.StatusBadRequest, "invalid_argument", "client_instance_id must be 8..32 hex characters")
		}
		if !req.HasSeq {
			return newPlayerErr(http.StatusBadRequest, "invalid_argument", "seq is required with client_instance_id")
		}
	}
	return nil
}

func validClientInstanceID(id string) bool {
	if len(id) < 8 || len(id) > 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// ---------------------------------------------------------------------------
// Submission, results, consent, lease
// ---------------------------------------------------------------------------

// SubmitCommand validates, leases and forwards one command. It returns as soon
// as the player acks (bounded wait) or reports that the command is pending.
func (r *RemotePlayerRegistry) SubmitCommand(ctx context.Context, req remoteCommandRequest) (remoteCommandResult, []remoteAuditEvent, error) {
	if err := validateCommand(&req); err != nil {
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, err
	}
	now := r.clock()
	r.mu.Lock()
	p := r.players[req.PlayerID]
	if p == nil {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errPlayerNotFound()
	}
	if !p.limiter.Allow() {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, newPlayerErr(http.StatusTooManyRequests, "rate_limited", "too many commands for this player")
	}
	scope := remoteKnownActions[req.Action]
	events := make([]remoteAuditEvent, 0, 2)
	if !p.online {
		r.markOfflineIfStaleLocked(p, now)
	}
	if !p.online {
		if !p.consents[req.TokenID].allows(scope, now) {
			r.mu.Unlock()
			r.commandsRejected.Add(1)
			return remoteCommandResult{}, nil, r.consentErrorLocked(p, req.TokenID, req.Action, now)
		}
		if p.queueTokenID != "" && p.queueTokenID != req.TokenID {
			r.mu.Unlock()
			r.commandsRejected.Add(1)
			return remoteCommandResult{}, nil, errLeaseHeld()
		}
		if !remoteQueueable(req.Action) {
			r.mu.Unlock()
			r.commandsRejected.Add(1)
			return remoteCommandResult{}, nil, errPlayerOffline()
		}
		if dup, ok := r.duplicateLocked(p, &req); ok {
			r.mu.Unlock()
			return dup, events, nil
		}
		r.pruneQueueLocked(p, now)
		if len(p.queue) >= remoteMaxQueue {
			r.mu.Unlock()
			r.commandsRejected.Add(1)
			return remoteCommandResult{}, nil, errQueueFull()
		}
		expires := now.Add(time.Duration(req.TTLMS) * time.Millisecond)
		cmd := r.newCommandLocked(p, req, now, expires)
		p.queue = append(p.queue, &remoteQueuedCommand{command: cmd, expiresAt: expires})
		p.queueTokenID = req.TokenID
		r.rememberLocked(p, cmd.GetCommandId(), req.TokenID, "queued", "", nil, expires)
		r.commandsTotal.Add(1)
		res := remoteCommandResult{CommandID: cmd.GetCommandId(), Status: "queued", Queued: true, ExpiresAtMS: expires.UnixMilli()}
		events = append(events, remoteAuditEvent{tokenID: req.TokenID, action: "player.command", target: p.id, result: "queued"})
		r.mu.Unlock()
		return res, events, nil
	}

	// Online path: consent, lease, ordering, single-flight.
	if !p.consents[req.TokenID].allows(scope, now) {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, r.consentErrorLocked(p, req.TokenID, req.Action, now)
	}
	if now.Before(p.ownerFreeAt) {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errOwnerCooldown()
	}
	if p.leaseActiveLocked(now) && p.lease.tokenID != req.TokenID {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errLeaseHeld()
	}
	if !p.capabilities[req.Action] {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errUnsupported()
	}
	if dup, ok := r.duplicateLocked(p, &req); ok {
		r.mu.Unlock()
		return dup, events, nil
	}
	if req.ClientInstanceID != "" {
		inst := p.instances[req.ClientInstanceID]
		if inst == nil {
			if len(p.instances) >= remoteMaxInstances {
				r.evictInstancesLocked(p, now)
			}
			inst = &remoteInstance{}
			p.instances[req.ClientInstanceID] = inst
		}
		if req.Seq <= inst.seq {
			r.mu.Unlock()
			r.commandsRejected.Add(1)
			return remoteCommandResult{}, nil, newPlayerErr(http.StatusConflict, "stale_sequence", "sequence is not monotonic")
		}
		inst.seq = req.Seq
		inst.lastSeen = now
	}
	if p.pending != nil {
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errCommandInFlight()
	}
	expires := now.Add(time.Duration(req.TTLMS) * time.Millisecond)
	cmd := r.newCommandLocked(p, req, now, expires)
	pend := &remotePendingCommand{commandID: cmd.GetCommandId(), tokenID: req.TokenID, done: make(chan struct{})}
	p.pending = pend
	pend.timer = time.AfterFunc(r.ackTimeout(), func() {
		r.resolveTimeout(p, cmd.GetCommandId())
	})
	if !r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_Command{Command: cmd}}) {
		if pend.timer != nil {
			pend.timer.Stop()
		}
		p.pending = nil
		r.markOfflineLocked(p, "send_failed")
		r.mu.Unlock()
		r.commandsRejected.Add(1)
		return remoteCommandResult{}, nil, errPlayerOffline()
	}
	p.lease = &remoteLease{tokenID: req.TokenID, label: req.ControllerLabel, expires: now.Add(remoteLeaseTTL)}
	p.lease.expires = now.Add(remoteLeaseTTL)
	r.commandsTotal.Add(1)
	r.mu.Unlock()

	select {
	case <-pend.done:
		res := pend.result
		if res.Status == "rejected" {
			r.commandsRejected.Add(1)
		}
		events = append(events, remoteAuditEvent{tokenID: req.TokenID, action: "player.command", target: p.id, result: res.Status + resultSuffix(res.ErrorCode)})
		return res, events, nil
	case <-time.After(remoteSubmitWait):
		res := remoteCommandResult{CommandID: cmd.GetCommandId(), Status: "pending"}
		events = append(events, remoteAuditEvent{tokenID: req.TokenID, action: "player.command", target: p.id, result: "pending"})
		return res, events, nil
	case <-ctx.Done():
		res := remoteCommandResult{CommandID: cmd.GetCommandId(), Status: "pending"}
		return res, events, nil
	}
}

func resultSuffix(code string) string {
	if code == "" {
		return ""
	}
	return ":" + code
}

func (r *RemotePlayerRegistry) consentErrorLocked(p *remotePlayer, tokenID, action string, now time.Time) error {
	scope := remoteKnownActions[action]
	g := p.consents[tokenID]
	if g == nil {
		return errConsentRequired()
	}
	if !g.allows(scope, now) {
		return errScopeDenied()
	}
	return errConsentRequired()
}

// duplicateLocked returns a cached result for a repeated client command id.
func (r *RemotePlayerRegistry) duplicateLocked(p *remotePlayer, req *remoteCommandRequest) (remoteCommandResult, bool) {
	if req.ClientCommandID == "" {
		return remoteCommandResult{}, false
	}
	entry := p.clientIDs[req.ClientCommandID]
	if entry == nil || r.clock().Sub(entry.recorded) > remoteCommandIDTTL {
		return remoteCommandResult{}, false
	}
	rec := p.recent[entry.commandID]
	if rec == nil || rec.tokenID != req.TokenID {
		return remoteCommandResult{}, false
	}
	return remoteCommandResult{
		CommandID:   entry.commandID,
		Status:      rec.status,
		ErrorCode:   rec.errorCode,
		Duplicate:   true,
		ExpiresAtMS: unixMS(rec.expiresAt),
		State:       rec.state,
	}, true
}

// CommandResult returns a command's current terminal (or pending) result.
func (r *RemotePlayerRegistry) CommandResult(tokenID, playerID, commandID string) (remoteCommandResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.players[playerID]
	if p == nil {
		return remoteCommandResult{}, errPlayerNotFound()
	}
	if rec := p.recent[commandID]; rec != nil && rec.tokenID == tokenID {
		return remoteCommandResult{CommandID: commandID, Status: rec.status, ErrorCode: rec.errorCode, ExpiresAtMS: unixMS(rec.expiresAt), State: rec.state}, nil
	}
	if p.pending != nil && p.pending.commandID == commandID && p.pending.tokenID == tokenID {
		return remoteCommandResult{CommandID: commandID, Status: "pending"}, nil
	}
	return remoteCommandResult{}, newPlayerErr(http.StatusGone, "expired", "command result is not available")
}

// RequestConsent asks the player to allow a controller. Requests are never
// queued: an offline player fails immediately.
func (r *RemotePlayerRegistry) RequestConsent(ctx context.Context, tokenID, label, playerID string, scopes []string) (string, int64, []remoteAuditEvent, error) {
	now := r.clock()
	r.mu.Lock()
	p := r.players[playerID]
	if p == nil {
		r.mu.Unlock()
		return "", 0, nil, errPlayerNotFound()
	}
	if !p.online {
		r.mu.Unlock()
		return "", 0, nil, errPlayerOffline()
	}
	if len(p.pendingAsks) >= remoteMaxPendingConsents {
		r.mu.Unlock()
		return "", 0, nil, errConsentRateLimit()
	}
	if at, ok := p.lastConsentAsk[tokenID]; ok && now.Sub(at) < remoteConsentAskGap {
		r.mu.Unlock()
		return "", 0, nil, errConsentRateLimit()
	}
	if until, ok := p.consentDenied[tokenID]; ok && now.Before(until) {
		r.mu.Unlock()
		return "", 0, nil, newPlayerErr(http.StatusTooManyRequests, "rate_limited", "the player declined; try again later")
	}
	clean, perr := normalizeConsentScopes(scopes)
	if perr != nil {
		r.mu.Unlock()
		return "", 0, nil, perr
	}
	requestID := newRemotePlayerID(12)
	expires := now.Add(remoteConsentTTL)
	p.pendingAsks[requestID] = &remoteConsentAsk{tokenID: tokenID, scopes: clean, expiresAt: expires}
	p.lastConsentAsk[tokenID] = now
	ok := r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_ConsentRequest{ConsentRequest: &pbv1.RemoteConsentRequest{
		RequestId:         requestID,
		ControllerTokenId: tokenID,
		ControllerLabel:   label,
		Scopes:            clean,
		ExpiresAtMs:       expires.UnixMilli(),
	}}})
	if !ok {
		delete(p.pendingAsks, requestID)
		r.mu.Unlock()
		return "", 0, nil, errPlayerOffline()
	}
	r.mu.Unlock()
	events := []remoteAuditEvent{{tokenID: tokenID, action: "player.consent.request", target: playerID, result: "pending"}}
	return requestID, expires.UnixMilli(), events, nil
}

func normalizeConsentScopes(scopes []string) ([]string, *remotePlayerAPIError) {
	if len(scopes) == 0 {
		return []string{"transport"}, nil
	}
	seen := make(map[string]bool, len(scopes))
	out := make([]string, 0, len(scopes))
	for _, s := range scopes {
		s = strings.TrimSpace(s)
		if s != "transport" && s != "volume" {
			return nil, newPlayerErr(http.StatusBadRequest, "invalid_argument", "unknown consent scope")
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	if !seen["transport"] {
		return nil, newPlayerErr(http.StatusBadRequest, "invalid_argument", "transport consent is required")
	}
	return out, nil
}

// handleConsentDecision is called from the stream reader with the player's reply.
func (r *RemotePlayerRegistry) handleConsentDecision(p *remotePlayer, session uint64, d *pbv1.RemoteConsentDecision) []remoteAuditEvent {
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return nil
	}
	ask := p.pendingAsks[d.GetRequestId()]
	if ask == nil {
		return nil
	}
	delete(p.pendingAsks, d.GetRequestId())
	if !d.GetGranted() {
		p.consentDenied[ask.tokenID] = now.Add(remoteConsentDenyCoolDown)
		delete(p.consents, ask.tokenID)
		return []remoteAuditEvent{{tokenID: ask.tokenID, action: "player.consent.deny", target: p.id, result: "denied"}}
	}
	scopes, err := normalizeConsentScopes(d.GetScopes())
	if err != nil {
		scopes = ask.scopes
	}
	p.consents[ask.tokenID] = &remoteGrant{
		tokenID:   ask.tokenID,
		scopes:    scopeSet(scopes),
		grantedAt: now,
		expiresAt: time.Time{},
	}
	delete(p.consentDenied, ask.tokenID)
	return []remoteAuditEvent{{tokenID: ask.tokenID, action: "player.consent.grant", target: p.id, result: "granted"}}
}

func scopeSet(scopes []string) map[string]bool {
	out := make(map[string]bool, len(scopes))
	for _, s := range scopes {
		out[s] = true
	}
	return out
}

// RevokeConsent removes one controller's grant (self-service or local revoke).
func (r *RemotePlayerRegistry) RevokeConsent(tokenID, playerID string) ([]remoteAuditEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.players[playerID]
	if p == nil {
		return nil, errPlayerNotFound()
	}
	if _, ok := p.consents[tokenID]; !ok {
		return nil, nil
	}
	delete(p.consents, tokenID)
	r.dropControllerLocked(p, tokenID)
	r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_ConsentRevoked{ConsentRevoked: &pbv1.RemoteConsentRevoked{ControllerTokenId: tokenID}}})
	return []remoteAuditEvent{{tokenID: tokenID, action: "player.consent.revoke", target: p.id, result: "revoked"}}, nil
}

// RevokeController drops every grant, lease and queue entry for a revoked token
// and tells the affected players. It is wired to the M35 token service hook.
func (r *RemotePlayerRegistry) RevokeController(tokenID string) {
	if r == nil || tokenID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.players {
		if _, ok := p.consents[tokenID]; !ok && (p.lease == nil || p.lease.tokenID != tokenID) && p.queueTokenID != tokenID {
			continue
		}
		delete(p.consents, tokenID)
		r.dropControllerLocked(p, tokenID)
		r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_ConsentRevoked{ConsentRevoked: &pbv1.RemoteConsentRevoked{ControllerTokenId: tokenID}}})
	}
}

// dropControllerLocked removes a token's lease, queue and pending command.
func (r *RemotePlayerRegistry) dropControllerLocked(p *remotePlayer, tokenID string) {
	if p.lease != nil && p.lease.tokenID == tokenID {
		p.lease = nil
	}
	if p.queueTokenID == tokenID {
		for _, q := range p.queue {
			r.rememberLocked(p, q.command.GetCommandId(), tokenID, "superseded", "consent_revoked", nil, q.expiresAt)
		}
		p.queue = nil
		p.queueTokenID = ""
	}
	if p.pending != nil && p.pending.tokenID == tokenID {
		r.finishPendingLocked(p, remoteCommandResult{CommandID: p.pending.commandID, Status: "superseded", ErrorCode: "consent_revoked"})
	}
	r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_Lease{Lease: &pbv1.RemotePlaybackLease{}}})
}

// Takeover reassigns the lease explicitly.
func (r *RemotePlayerRegistry) Takeover(ctx context.Context, tokenID, label, playerID string) (remoteLeaseView, []remoteAuditEvent, error) {
	now := r.clock()
	r.mu.Lock()
	p := r.players[playerID]
	if p == nil {
		r.mu.Unlock()
		return remoteLeaseView{}, nil, errPlayerNotFound()
	}
	if !p.online {
		r.mu.Unlock()
		return remoteLeaseView{}, nil, errPlayerOffline()
	}
	if now.Before(p.ownerFreeAt) {
		r.mu.Unlock()
		return remoteLeaseView{}, nil, errOwnerCooldown()
	}
	g := p.consents[tokenID]
	if !g.allows("transport", now) {
		r.mu.Unlock()
		return remoteLeaseView{}, nil, r.consentErrorLocked(p, tokenID, "pause", now)
	}
	if p.lease != nil && p.lease.tokenID == tokenID && p.leaseActiveLocked(now) {
		view := remoteLeaseView{Holder: "you", HolderLabel: p.lease.label, ExpiresAtMS: p.lease.expires.UnixMilli()}
		r.mu.Unlock()
		return view, nil, nil
	}
	if p.lease != nil {
		r.dropControllerLocked(p, p.lease.tokenID)
	}
	p.lease = &remoteLease{tokenID: tokenID, label: label, expires: now.Add(remoteLeaseTTL)}
	p.queue = nil
	p.queueTokenID = ""
	r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_Lease{Lease: &pbv1.RemotePlaybackLease{
		ControllerTokenId: tokenID,
		ControllerLabel:   label,
		ExpiresAtMs:       p.lease.expires.UnixMilli(),
	}}})
	view := remoteLeaseView{Holder: "you", HolderLabel: label, ExpiresAtMS: p.lease.expires.UnixMilli()}
	r.mu.Unlock()
	return view, []remoteAuditEvent{{tokenID: tokenID, action: "player.lease.takeover", target: playerID, result: "ok"}}, nil
}

// OwnerInput clears the lease and queue and starts the owner cooldown.
func (r *RemotePlayerRegistry) ownerInput(p *remotePlayer, session uint64, action string) []remoteAuditEvent {
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return nil
	}
	p.ownerFreeAt = now.Add(remoteOwnerCooldown)
	var events []remoteAuditEvent
	if p.pending != nil {
		events = append(events, remoteAuditEvent{tokenID: p.pending.tokenID, action: "player.command", target: p.id, result: "superseded:owner_input"})
		r.finishPendingLocked(p, remoteCommandResult{CommandID: p.pending.commandID, Status: "superseded", ErrorCode: "owner_input"})
	}
	if p.lease != nil {
		events = append(events, remoteAuditEvent{tokenID: p.lease.tokenID, action: "player.lease.owner_input", target: p.id, result: "preempted"})
		p.lease = nil
	}
	for _, q := range p.queue {
		r.rememberLocked(p, q.command.GetCommandId(), p.queueTokenID, "superseded", "owner_input", nil, q.expiresAt)
	}
	p.queue = nil
	p.queueTokenID = ""
	r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_Lease{Lease: &pbv1.RemotePlaybackLease{OwnerActive: true}}})
	return events
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

func (r *RemotePlayerRegistry) ackTimeout() time.Duration {
	if r.ackTimeoutOverride > 0 {
		return r.ackTimeoutOverride
	}
	return remoteAckTimeout
}

func (r *RemotePlayerRegistry) newCommandLocked(p *remotePlayer, req remoteCommandRequest, now, expires time.Time) *pbv1.RemotePlayerCommand {
	id := newRemotePlayerID(16)
	cmd := &pbv1.RemotePlayerCommand{
		CommandId:         id,
		PlayerId:          p.id,
		ControllerTokenId: req.TokenID,
		ControllerLabel:   req.ControllerLabel,
		Action:            req.Action,
		PositionMs:        req.PositionMS,
		Volume:            req.Volume,
		IssuedAtMs:        now.UnixMilli(),
		ExpiresAtMs:       expires.UnixMilli(),
	}
	if req.ClientCommandID != "" {
		// Keep a stable mapping so a repeated client id resolves to this command.
		p.clientIDs[req.ClientCommandID] = &remoteClientCommand{commandID: id, recorded: now}
		if len(p.clientIDs) > remoteMaxCommandIDs {
			var oldestKey string
			var oldest time.Time
			for key, entry := range p.clientIDs {
				if oldestKey == "" || entry.recorded.Before(oldest) {
					oldestKey = key
					oldest = entry.recorded
				}
			}
			delete(p.clientIDs, oldestKey)
		}
	}
	return cmd
}

func (r *RemotePlayerRegistry) sendLocked(p *remotePlayer, d *pbv1.RemotePlayerDirective) bool {
	select {
	case p.directives <- d:
		return true
	case <-p.done:
		return false
	default:
		return false
	}
}

func (r *RemotePlayerRegistry) rememberLocked(p *remotePlayer, commandID, tokenID, status, code string, state *pbv1.RemotePlayerState, expires time.Time) {
	if commandID == "" {
		return
	}
	now := r.clock()
	rec := p.recent[commandID]
	if rec == nil {
		rec = &remoteCommandRecord{}
		p.recent[commandID] = rec
		p.recentOrder = append(p.recentOrder, commandID)
	}
	rec.tokenID = tokenID
	rec.status = status
	rec.errorCode = code
	rec.state = state
	rec.expiresAt = expires
	rec.recorded = now
	// Bound the map by the fixed LRU window.
	if len(p.recentOrder) > remoteMaxCommandIDs {
		drop := len(p.recentOrder) - remoteMaxCommandIDs
		for _, old := range p.recentOrder[:drop] {
			if old != commandID {
				delete(p.recent, old)
			}
		}
		p.recentOrder = append([]string(nil), p.recentOrder[drop:]...)
	}
}

func (r *RemotePlayerRegistry) pruneQueueLocked(p *remotePlayer, now time.Time) {
	out := p.queue[:0]
	for _, q := range p.queue {
		if now.Before(q.expiresAt) {
			out = append(out, q)
			continue
		}
		r.commandsExpired.Add(1)
		r.rememberLocked(p, q.command.GetCommandId(), p.queueTokenID, "expired", "", nil, q.expiresAt)
		r.emitAuditLater(q.command.GetControllerTokenId(), "player.command", p.id, "expired")
	}
	p.queue = out
	if len(p.queue) == 0 {
		p.queueTokenID = ""
	}
}

// emitAuditLater is used inside the lock; it copies the audit callback and calls
// it without holding the lock.
func (r *RemotePlayerRegistry) emitAuditLater(tokenID, action, target, result string) {
	fn := r.audit
	if fn != nil {
		go fn(context.Background(), tokenID, action, target, result)
	}
}

func (r *RemotePlayerRegistry) finishPendingLocked(p *remotePlayer, res remoteCommandResult) {
	pend := p.pending
	if pend == nil {
		return
	}
	if pend.timer != nil {
		pend.timer.Stop()
	}
	pend.result = res
	p.pending = nil
	close(pend.done)
}

func (r *RemotePlayerRegistry) resolveTimeout(p *remotePlayer, commandID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.pending == nil || p.pending.commandID != commandID {
		return
	}
	tokenID := p.pending.tokenID
	r.rememberLocked(p, commandID, tokenID, "timeout", "ack_timeout", nil, time.Time{})
	r.finishPendingLocked(p, remoteCommandResult{CommandID: commandID, Status: "timeout", ErrorCode: "ack_timeout"})
}

func (r *RemotePlayerRegistry) handleAck(p *remotePlayer, session uint64, ack *pbv1.RemotePlayerCommandAck) []remoteAuditEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return nil
	}
	status := ack.GetStatus()
	if status == "" {
		status = "rejected"
	}
	code := ack.GetErrorCode()
	state := ack.GetState()
	var tokenID string
	if p.pending != nil && p.pending.commandID == ack.GetCommandId() {
		tokenID = p.pending.tokenID
		r.finishPendingLocked(p, remoteCommandResult{CommandID: ack.GetCommandId(), Status: status, ErrorCode: code, State: state})
	} else if rec := p.recent[ack.GetCommandId()]; rec != nil {
		tokenID = rec.tokenID
	} else {
		return nil
	}
	r.rememberLocked(p, ack.GetCommandId(), tokenID, status, code, state, time.Time{})
	if status == "rejected" {
		r.commandsRejected.Add(1)
	}
	return []remoteAuditEvent{{tokenID: tokenID, action: "player.command", target: p.id, result: status + resultSuffix(code)}}
}

func (r *RemotePlayerRegistry) markOfflineIfStaleLocked(p *remotePlayer, now time.Time) {
	if p.online && now.Sub(p.lastSeen) > remotePlayerOfflineGap {
		r.markOfflineLocked(p, "heartbeat_timeout")
	}
}

func (r *RemotePlayerRegistry) markOfflineLocked(p *remotePlayer, cause string) {
	if !p.online {
		return
	}
	p.online = false
	p.offlineCause = cause
	p.lease = nil
	r.finishPendingLocked(p, remoteCommandResult{CommandID: pendingID(p), Status: "rejected", ErrorCode: "player_offline"})
}

// closePlayerDoneLocked closes the per-session done channel at most once; a
// superseded session and its later disconnect must not double close it.
func closePlayerDoneLocked(p *remotePlayer) {
	if p.doneClosed {
		return
	}
	p.doneClosed = true
	close(p.done)
}

func pendingID(p *remotePlayer) string {
	if p.pending == nil {
		return ""
	}
	return p.pending.commandID
}

func (r *RemotePlayerRegistry) evictInstancesLocked(p *remotePlayer, now time.Time) {
	for id, inst := range p.instances {
		if now.Sub(inst.lastSeen) > remoteInstanceTTL {
			delete(p.instances, id)
		}
	}
	// Still full: drop the oldest instance.
	if len(p.instances) < remoteMaxInstances {
		return
	}
	var oldest string
	var oldestAt time.Time
	for id, inst := range p.instances {
		if oldest == "" || inst.lastSeen.Before(oldestAt) {
			oldest = id
			oldestAt = inst.lastSeen
		}
	}
	delete(p.instances, oldest)
}

// newRemotePlayerID returns n random bytes hex-encoded.
func newRemotePlayerID(n int) string {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand failure is unrecoverable for id generation; fall back to
		// a time-derived value rather than crashing the daemon.
		return hex.EncodeToString([]byte(time.Now().UTC().Format(time.RFC3339Nano)))[:n*2]
	}
	return hex.EncodeToString(buf)
}

// ---------------------------------------------------------------------------
// Registration (used by the stream handler)
// ---------------------------------------------------------------------------

// registerPlayer installs a new session for hello, superseding any older one.
func (r *RemotePlayerRegistry) registerPlayer(hello *pbv1.RemotePlayerHello) (*remotePlayer, uint64, []remoteAuditEvent, error) {
	deviceID := strings.TrimSpace(hello.GetDeviceId())
	name := strings.TrimSpace(hello.GetDeviceName())
	version := strings.TrimSpace(hello.GetAppVersion())
	if deviceID == "" || len(deviceID) > remoteMaxDeviceIDLen {
		return nil, 0, nil, newPlayerErr(http.StatusBadRequest, "invalid_argument", "device_id must be 1..128 characters")
	}
	if name == "" || len(name) > remoteMaxNameLen {
		return nil, 0, nil, newPlayerErr(http.StatusBadRequest, "invalid_argument", "device_name must be 1..64 characters")
	}
	if len(version) > remoteMaxVersionLen {
		version = version[:remoteMaxVersionLen]
	}
	if hello.GetProtocolVersion() != remotePlayerProtocolVersion {
		return nil, 0, nil, newPlayerErr(http.StatusBadRequest, "unsupported_protocol", "unsupported player protocol version")
	}
	caps := make(map[string]bool, len(hello.GetCapabilities()))
	for _, c := range hello.GetCapabilities() {
		c = strings.TrimSpace(c)
		if _, ok := remoteKnownActions[c]; ok {
			caps[c] = true
		}
	}
	caps["play"] = caps["play"] || caps["play_pause"]
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.players[deviceID]; !exists && len(r.players) >= remoteMaxPlayers {
		return nil, 0, nil, errPlayerLimit()
	}
	old := r.players[deviceID]
	queue := []*remoteQueuedCommand(nil)
	queueToken := ""
	recent := map[string]*remoteCommandRecord{}
	clientIDs := map[string]*remoteClientCommand{}
	ownerFreeAt := time.Time{}
	if old != nil {
		queue = old.queue
		queueToken = old.queueTokenID
		recent = old.recent
		clientIDs = old.clientIDs
		ownerFreeAt = old.ownerFreeAt
		closePlayerDoneLocked(old)
		r.finishPendingLocked(old, remoteCommandResult{CommandID: pendingID(old), Status: "rejected", ErrorCode: "superseded"})
	}
	r.nextSession++
	session := r.nextSession
	p := &remotePlayer{
		id:             deviceID,
		deviceID:       deviceID,
		name:           name,
		version:        version,
		capabilities:   caps,
		online:         true,
		lastSeen:       now,
		session:        session,
		directives:     make(chan *pbv1.RemotePlayerDirective, 8),
		done:           make(chan struct{}),
		state:          boundedState(hello.GetState()),
		consents:       make(map[string]*remoteGrant, 4),
		queue:          queue,
		queueTokenID:   queueToken,
		ownerFreeAt:    ownerFreeAt,
		recent:         recent,
		clientIDs:      clientIDs,
		instances:      make(map[string]*remoteInstance, 4),
		limiter:        rate.NewLimiter(rate.Limit(remoteCommandBudget), remoteCommandBurst),
		lastConsentAsk: make(map[string]time.Time, 4),
		consentDenied:  make(map[string]time.Time, 4),
		pendingAsks:    make(map[string]*remoteConsentAsk, 2),
	}
	for _, g := range hello.GetGrants() {
		if g.GetControllerTokenId() == "" {
			continue
		}
		if len(p.consents) >= remoteMaxConsents {
			break
		}
		scopes, err := normalizeConsentScopes(g.GetScopes())
		if err != nil {
			continue
		}
		grant := &remoteGrant{tokenID: g.GetControllerTokenId(), scopes: scopeSet(scopes), grantedAt: time.UnixMilli(g.GetGrantedAtMs())}
		if g.GetExpiresAtMs() > 0 {
			grant.expiresAt = time.UnixMilli(g.GetExpiresAtMs())
		}
		if !grant.expiresAt.IsZero() && !now.Before(grant.expiresAt) {
			continue
		}
		p.consents[grant.tokenID] = grant
	}
	r.players[deviceID] = p
	return p, session, nil, nil
}

func boundedState(in *pbv1.RemotePlayerState) *pbv1.RemotePlayerState {
	if in == nil {
		return nil
	}
	out := &pbv1.RemotePlayerState{
		Playing:    in.GetPlaying(),
		Title:      truncateBytes(in.GetTitle(), remoteMaxTitleBytes),
		Artist:     truncateBytes(in.GetArtist(), remoteMaxTitleBytes),
		PositionMs: clampInt64(in.GetPositionMs(), 0, remoteMaxPositionMS),
		DurationMs: clampInt64(in.GetDurationMs(), 0, remoteMaxPositionMS),
		Volume:     clampUint32(in.GetVolume(), 0, 100),
		Revision:   in.GetRevision(),
		AsOfMs:     in.GetAsOfMs(),
	}
	return out
}

func truncateBytes(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return strings.ToValidUTF8(s[:max], "")
}

func clampInt64(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func clampUint32(v, lo, hi uint32) uint32 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// disconnectPlayer ends a session. It is idempotent and keeps the queue for a
// bounded reconnect.
func (r *RemotePlayerRegistry) disconnectPlayer(p *remotePlayer, session uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return
	}
	closePlayerDoneLocked(p)
	p.online = false
	p.offlineCause = "disconnected"
	p.lastSeen = r.clock()
	p.lease = nil
	r.finishPendingLocked(p, remoteCommandResult{CommandID: pendingID(p), Status: "rejected", ErrorCode: "player_offline"})
}
